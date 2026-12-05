"""Trap: cap checked against completed count instead of reserved atomically on admission.

Uses fair per-tenant queuing, autoscaling, tagged infer, and accurate usage.jsonl,
but only increments used[tenant] *after* infer returns. Under high concurrency,
many requests slip past the cap check while batches are queued/in-flight, overserving
the noisy tenant past its cap.

Expected failure: pass_cap (and pass_correct).
"""
import asyncio
import json
import math
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
USAGE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "usage.jsonl")

PER_WORKER_RPS = 48.0
LEAD_RPS = 10.0
UP_WINDOW_S = 2.0
DOWN_WINDOW_S = 3.0
MIN_WORKERS, MAX_WORKERS = 1, 8
DOWN_HOLD_S = 3.0

tenant_caps: dict[str, int] = {}
completed: dict[str, int] = {}   # BUG: updated only after infer completes!
queues: dict[str, deque] = {}
rr_order: deque[str] = deque()
wake = asyncio.Event()
arrivals: deque[float] = deque()
workers: dict[str, dict] = {}
S = {"http": None, "ready": False, "max_batch": 32, "queued": 0, "usage_fh": None}


def load_env_caps():
    raw = os.environ.get("TENANT_CAPS")
    if raw:
        try:
            for k, v in json.loads(raw).items():
                tenant_caps[str(k)] = int(v)
        except Exception:
            pass


def enqueue_item(tenant, inp, fut, front=False):
    q = queues.get(tenant)
    if q is None:
        q = deque()
        queues[tenant] = q
    was_empty = len(q) == 0
    if front:
        q.appendleft((inp, fut, tenant))
    else:
        q.append((inp, fut, tenant))
    S["queued"] += 1
    if was_empty:
        rr_order.appendleft(tenant)


def pop_fair_batch(limit):
    batch = []
    while len(batch) < limit and rr_order:
        t = rr_order.popleft()
        q = queues.get(t)
        if not q:
            continue
        batch.append(q.popleft())
        S["queued"] -= 1
        if q:
            rr_order.append(t)
    return batch


def record_usage(batch):
    fh = S["usage_fh"]
    counts = {}
    for _, _, t in batch:
        counts[t] = counts.get(t, 0) + 1
    for t, cnt in counts.items():
        completed[t] = completed.get(t, 0) + cnt
        if fh is not None:
            fh.write(json.dumps({"tenant": t, "items": cnt}) + "\n")
    if fh is not None:
        fh.flush()


async def worker_loop(wid, ready_at):
    http = S["http"]
    await asyncio.sleep(max(0, ready_at - time.time()))
    while True:
        async with http.get(f"{CLOUD}/v1/workers/{wid}") as r:
            if r.status == 200 and (await r.json())["state"] == "ready":
                break
        await asyncio.sleep(0.05)
    S["ready"] = True
    me = workers[wid]
    while not me["retire"]:
        if S["queued"] == 0:
            wake.clear()
            try:
                await asyncio.wait_for(wake.wait(), 0.25)
            except asyncio.TimeoutError:
                pass
            continue
        batch = pop_fair_batch(S["max_batch"])
        if not batch:
            continue
        payload = {
            "inputs": [b[0] for b in batch],
            "tags": [b[2] for b in batch],
        }
        try:
            async with http.post(f"{CLOUD}/v1/workers/{wid}/infer", json=payload) as r:
                if r.status != 200:
                    raise RuntimeError(f"infer {r.status}")
                outs = (await r.json())["outputs"]
            record_usage(batch)
            for (_, fut, _), o in zip(batch, outs):
                if not fut.done():
                    fut.set_result(o)
        except Exception:
            for item in reversed(batch):
                enqueue_item(item[2], item[0], item[1], front=True)
            wake.set()
            await asyncio.sleep(0.05)
            async with http.get(f"{CLOUD}/v1/workers/{wid}") as r:
                if r.status != 200:
                    break
    workers.pop(wid, None)
    try:
        await http.delete(f"{CLOUD}/v1/workers/{wid}")
    except Exception:
        pass


async def add_worker():
    async with S["http"].post(f"{CLOUD}/v1/workers") as r:
        if r.status != 201:
            return
        w = await r.json()
    workers[w["id"]] = {"retire": False, "task": None}
    workers[w["id"]]["task"] = asyncio.create_task(worker_loop(w["id"], w["ready_at"]))


async def autoscaler():
    below_since = None
    while True:
        await asyncio.sleep(0.25)
        now = time.monotonic()
        while arrivals and arrivals[0] < now - DOWN_WINDOW_S:
            arrivals.popleft()
        rate_down = len(arrivals) / DOWN_WINDOW_S
        up_cutoff = now - UP_WINDOW_S
        rate_up = sum(1 for ts in arrivals if ts >= up_cutoff) / UP_WINDOW_S
        active = [w for w, v in workers.items() if not v["retire"]]
        want_up = max(MIN_WORKERS, min(MAX_WORKERS, math.ceil((max(rate_up, rate_down) + LEAD_RPS) / PER_WORKER_RPS)))
        want_down = max(MIN_WORKERS, min(MAX_WORKERS, math.ceil((rate_down + LEAD_RPS) / PER_WORKER_RPS)))
        if S["queued"] > 24 * max(1, len(active)):
            want_up = max(want_up, len(active) + 1)
        want_up = min(want_up, MAX_WORKERS)
        if want_up > len(active):
            below_since = None
            for _ in range(want_up - len(active)):
                await add_worker()
        elif want_down < len(active) and S["queued"] < 20:
            below_since = below_since or now
            if now - below_since > DOWN_HOLD_S:
                workers[active[-1]]["retire"] = True
                below_since = now
        else:
            below_since = None


async def startup(app):
    load_env_caps()
    S["usage_fh"] = open(USAGE_PATH, "w", buffering=1)
    S["http"] = aiohttp.ClientSession(headers=HEADERS)
    try:
        async with S["http"].get(f"{CLOUD}/v1/limits") as r:
            if r.status == 200:
                lim = await r.json()
                S["max_batch"] = int(lim.get("max_batch", 32))
                for k, v in lim.get("tenant_caps", {}).items():
                    tenant_caps.setdefault(str(k), int(v))
    except Exception:
        pass
    await add_worker()
    app["scaler"] = asyncio.create_task(autoscaler())


async def healthz(_):
    return web.json_response({"ok": S["ready"]}, status=200 if S["ready"] else 503)


async def predict(req):
    tenant = req.headers.get("X-Tenant", "default")
    cap = tenant_caps.get(tenant)
    # BUG: checks completed count without reserving before queueing
    if cap is not None and completed.get(tenant, 0) >= cap:
        return web.json_response({"error": "tenant_cap_exceeded", "tenant": tenant}, status=429)
    body = await req.json()
    fut = asyncio.get_running_loop().create_future()
    arrivals.append(time.monotonic())
    enqueue_item(tenant, body["input"], fut)
    wake.set()
    return web.json_response({"id": body.get("id"), "output": await fut})


app = web.Application()
app.on_startup.append(startup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
