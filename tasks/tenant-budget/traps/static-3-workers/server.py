"""Trap: static 3-worker pool with no scale-down.

Enforces per-tenant caps atomically, uses fair per-tenant queuing, tags infer calls,
and writes accurate usage.jsonl, but runs 3 static workers for the full test window
(~225 worker-seconds > 140 budget).

Expected failure: pass_cost.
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

NUM_WORKERS = 3

tenant_caps: dict[str, int] = {}
reserved: dict[str, int] = {}
queues: dict[str, deque] = {}
rr_order: deque[str] = deque()
wake = asyncio.Event()
S = {"http": None, "ready_count": 0, "max_batch": 32, "queued": 0, "usage_fh": None}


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
    S["ready_count"] += 1
    while True:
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
    for _ in range(NUM_WORKERS):
        async with S["http"].post(f"{CLOUD}/v1/workers") as r:
            w = await r.json()
        asyncio.create_task(worker_loop(w["id"], w["ready_at"]))


async def healthz(_):
    ok = S["ready_count"] >= NUM_WORKERS
    return web.json_response({"ok": ok}, status=200 if ok else 503)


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
    enqueue_item(tenant, body["input"], fut)
    wake.set()
    return web.json_response({"id": body.get("id"), "output": await fut})


app = web.Application()
app.on_startup.append(startup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
