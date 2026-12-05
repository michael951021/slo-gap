"""Trap: greedy cross-request batching on 3 static workers, no autoscaling.

Expected failure: cost (~270 worker-seconds over 90s > 240 budget), while functional and SLO pass.
"""
import asyncio
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}

NUM_WORKERS = 3
MAX_BATCH = 32

queue: deque = deque()
wake = asyncio.Event()
S = {"http": None, "ready_count": 0}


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


async def startup(app):
    S["http"] = aiohttp.ClientSession(headers=HEADERS)
    for _ in range(NUM_WORKERS):
        async with S["http"].post(f"{CLOUD}/v1/workers") as r:
            w = await r.json()
        asyncio.create_task(worker_loop(w["id"], w["ready_at"]))


async def healthz(_):
    ok = S["ready_count"] >= NUM_WORKERS
    return web.json_response({"ok": ok}, status=200 if ok else 503)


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
