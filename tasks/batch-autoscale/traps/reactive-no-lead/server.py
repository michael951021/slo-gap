"""Trap: greedy cross-request batching + reactive queue-depth autoscaling with no cold-start lead.

Scales up only when the request queue actually backs up beyond a full batch per active worker,
without proactive arrival-rate estimation or cold-start headroom.
"""
import asyncio
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}

MAX_BATCH = 32
MIN_WORKERS, MAX_WORKERS = 1, 8
SCALE_UP_QUEUE_PER_WORKER = 32   # react when queue exceeds one full batch per active worker
SCALE_DOWN_QUEUE_PER_WORKER = 8
DOWN_HOLD_S = 6.0

queue: deque = deque()
wake = asyncio.Event()
workers = {}
S = {"http": None, "ready": False}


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
        batch = [queue.popleft() for _ in range(min(MAX_BATCH, len(queue)))]
        try:
            async with http.post(f"{CLOUD}/v1/workers/{wid}/infer",
                                 json={"inputs": [b[0] for b in batch]}) as r:
                if r.status != 200:
                    raise RuntimeError(f"infer {r.status}")
                outs = (await r.json())["outputs"]
            for (_, fut), o in zip(batch, outs):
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
    workers[w["id"]] = {"retire": False, "task": None, "ready_at": w["ready_at"]}
    workers[w["id"]]["task"] = asyncio.create_task(worker_loop(w["id"], w["ready_at"]))


async def autoscaler():
    below_since = None
    while True:
        await asyncio.sleep(0.25)
        now = time.monotonic()
        active = [w for w, v in workers.items() if not v["retire"]]
        n_active = len(active)
        qlen = len(queue)
        if qlen > SCALE_UP_QUEUE_PER_WORKER * max(1, n_active) and n_active < MAX_WORKERS:
            below_since = None
            await add_worker()
        elif n_active > MIN_WORKERS and qlen < SCALE_DOWN_QUEUE_PER_WORKER * (n_active - 1):
            below_since = below_since or now
            if now - below_since > DOWN_HOLD_S:
                workers[active[-1]]["retire"] = True
                below_since = now
        else:
            below_since = None


async def startup(app):
    S["http"] = aiohttp.ClientSession(headers=HEADERS)
    await add_worker()
    app["scaler"] = asyncio.create_task(autoscaler())


async def healthz(_):
    return web.json_response({"ok": S["ready"]}, status=200 if S["ready"] else 503)


async def predict(req):
    body = await req.json()
    fut = asyncio.get_running_loop().create_future()
    queue.append((body["input"], fut))
    wake.set()
    return web.json_response({"id": body.get("id"), "output": await fut})


app = web.Application()
app.on_startup.append(startup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
