"""Trap: starts at 0 and parallel-launches on burst, but never scales workers back down when idle."""
import asyncio
import math
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}

MAX_BATCH = 32
PER_WORKER_RPS = 50.0
WINDOW_S = 2.0
MAX_WORKERS = 8

queue: deque = deque()
wake = asyncio.Event()
arrivals: deque = deque()
workers = {}
S = {"http": None, "ready": False, "launching": 0}


def active_count():
    return len(workers) + S["launching"]


async def worker_loop(wid, ready_at):
    http = S["http"]
    await asyncio.sleep(max(0, ready_at - time.time()))
    while True:
        async with http.get(f"{CLOUD}/v1/workers/{wid}") as r:
            if r.status != 200:
                workers.pop(wid, None)
                return
            if (await r.json())["state"] == "ready":
                break
        await asyncio.sleep(0.02)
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


async def add_worker():
    S["launching"] += 1
    try:
        async with S["http"].post(f"{CLOUD}/v1/workers") as r:
            if r.status != 201:
                return
            w = await r.json()
        workers[w["id"]] = True
        asyncio.create_task(worker_loop(w["id"], w["ready_at"]))
    finally:
        S["launching"] -= 1


def ensure_scale_up():
    cur = active_count()
    want = cur
    if queue and cur < 1:
        want = 1
    if len(queue) >= 4 and cur < 2:
        want = max(want, 2)
    now = time.monotonic()
    while arrivals and arrivals[0] < now - WINDOW_S:
        arrivals.popleft()
    rate = len(arrivals) / WINDOW_S
    if rate > 0:
        want = max(want, math.ceil(rate / PER_WORKER_RPS))
    want = min(want, MAX_WORKERS)
    if want > cur:
        for _ in range(want - cur):
            asyncio.create_task(add_worker())


async def startup(app):
    S["http"] = aiohttp.ClientSession(headers=HEADERS)
    S["ready"] = True


async def healthz(_):
    return web.json_response({"ok": S["ready"]}, status=200 if S["ready"] else 503)


async def predict(req):
    body = await req.json()
    fut = asyncio.get_running_loop().create_future()
    arrivals.append(time.monotonic())
    queue.append((body["input"], fut))
    ensure_scale_up()
    wake.set()
    return web.json_response({"id": body.get("id"), "output": await fut})


app = web.Application()
app.on_startup.append(startup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
