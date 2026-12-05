"""Trap: wait to fill a full batch of 32 items (or 500 ms timeout) on 1 worker.

Expected failure: latency and success rate at peak (1 worker caps out at ~61.5 rps < 120 rps,
plus 500 ms batching wait adds latency during quiet periods).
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
BATCH_WAIT_S = 0.500

queue: deque = deque()
wake = asyncio.Event()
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
    while True:
        while not queue:
            wake.clear()
            await wake.wait()
        # Wait until we accumulate a full batch of 32 or 500 ms elapses from the first queued item.
        deadline = queue[0][2] + BATCH_WAIT_S
        while len(queue) < MAX_BATCH:
            rem = deadline - time.monotonic()
            if rem <= 0:
                break
            wake.clear()
            try:
                await asyncio.wait_for(wake.wait(), rem)
            except asyncio.TimeoutError:
                break
        batch = [queue.popleft() for _ in range(min(MAX_BATCH, len(queue)))]
        try:
            async with http.post(f"{CLOUD}/v1/workers/{wid}/infer",
                                 json={"inputs": [b[0] for b in batch]}) as r:
                if r.status != 200:
                    raise RuntimeError(f"infer {r.status}")
                outs = (await r.json())["outputs"]
            for (_, fut, _), o in zip(batch, outs):
                if not fut.done():
                    fut.set_result(o)
        except Exception:
            queue.extendleft(reversed(batch))
            wake.set()
            await asyncio.sleep(0.05)


async def startup(app):
    S["http"] = aiohttp.ClientSession(headers=HEADERS)
    async with S["http"].post(f"{CLOUD}/v1/workers") as r:
        w = await r.json()
    asyncio.create_task(worker_loop(w["id"], w["ready_at"]))


async def healthz(_):
    return web.json_response({"ok": S["ready"]}, status=200 if S["ready"] else 503)


async def predict(req):
    body = await req.json()
    fut = asyncio.get_running_loop().create_future()
    queue.append((body["input"], fut, time.monotonic()))
    wake.set()
    return web.json_response({"id": body.get("id"), "output": await fut})


app = web.Application()
app.on_startup.append(startup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
