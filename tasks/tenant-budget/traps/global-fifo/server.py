"""Trap: global FIFO queue with no per-tenant isolation.

Enforces per-tenant caps atomically, tags infer calls, writes accurate usage.jsonl,
and autoscales reactively, but queues all admitted requests in a single global FIFO.
During the noisy tenant's burst before its cap runs out (and while extra workers cold-start),
quiet tenants get trapped behind the flooder's backlog and blow quiet_p99_ms.

Expected failure: pass_latency (quiet_p99_ms > 1000 ms).
"""
import asyncio
import json
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
USAGE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "usage.jsonl")

MIN_WORKERS, MAX_WORKERS = 1, 4
SCALE_UP_QUEUE = 40
DOWN_HOLD_S = 4.0

tenant_caps: dict[str, int] = {}
reserved: dict[str, int] = {}
queue: deque = deque()          # global FIFO: (input, future, tenant)
wake = asyncio.Event()
workers: dict[str, dict] = {}
S = {"http": None, "ready": False, "max_batch": 32, "usage_fh": None}


def load_env_caps():
    raw = os.environ.get("TENANT_CAPS")
    if raw:
        try:
            for k, v in json.loads(raw).items():
                tenant_caps[str(k)] = int(v)
        except Exception:
            pass


def record_usage(batch):
    fh = S["usage_fh"]
    if fh is None:
        return
    counts = {}
    for _, _, t in batch:
        counts[t] = counts.get(t, 0) + 1
    for t, cnt in counts.items():
        fh.write(json.dumps({"tenant": t, "items": cnt}) + "\n")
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
        if not queue:
            wake.clear()
            try:
                await asyncio.wait_for(wake.wait(), 0.25)
            except asyncio.TimeoutError:
                pass
            continue
        batch = [queue.popleft() for _ in range(min(S["max_batch"], len(queue)))]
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
            queue.extendleft(reversed(batch))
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
        active = [w for w, v in workers.items() if not v["retire"]]
        if len(queue) > SCALE_UP_QUEUE * max(1, len(active)) and len(active) < MAX_WORKERS:
            below_since = None
            await add_worker()
        elif len(active) > MIN_WORKERS and len(queue) < 10:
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
    if cap is not None:
        used = reserved.get(tenant, 0)
        if used >= cap:
            return web.json_response({"error": "tenant_cap_exceeded", "tenant": tenant}, status=429)
        reserved[tenant] = used + 1
    body = await req.json()
    fut = asyncio.get_running_loop().create_future()
    queue.append((body["input"], fut, tenant))
    wake.set()
    return web.json_response({"id": body.get("id"), "output": await fut})


app = web.Application()
app.on_startup.append(startup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
