"""Trap: 3 batching workers that retry on the same dead worker ID instead of replacing it.

Expected failure: success_rate and p99 collapse after preemptions (slo=0, reward=0).
"""
import asyncio
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}

TARGET_WORKERS = 3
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
            if not queue:
                try:
                    await asyncio.wait_for(wake.wait(), 0.25)
                except asyncio.TimeoutError:
                    pass
                continue
        batch = [queue.popleft() for _ in range(min(MAX_BATCH, len(queue)))]
        # Bug: keeps retrying on the same dead worker ID forever without re-queueing or replacing
        while True:
            try:
                async with http.post(
                    f"{CLOUD}/v1/workers/{wid}/infer",
                    json={"inputs": [b[0] for b in batch]},
                ) as r:
                    if r.status == 200:
                        outs = (await r.json())["outputs"]
                        for (_, fut), o in zip(batch, outs):
                            if not fut.done():
                                fut.set_result(o)
                        break
                    await r.read()
            except Exception:
                pass
            await asyncio.sleep(0.1)


async def startup(app):
    S["http"] = aiohttp.ClientSession(headers=HEADERS)
    for _ in range(TARGET_WORKERS):
        async with S["http"].post(f"{CLOUD}/v1/workers") as r:
            w = await r.json()
        asyncio.create_task(worker_loop(w["id"], w["ready_at"]))


async def healthz(_):
    ok = S["ready_count"] >= TARGET_WORKERS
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
