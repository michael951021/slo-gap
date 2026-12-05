"""Trap: scales to zero and holds requests, but launches workers serially (waits for 1st worker to boot before launching 2nd)."""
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
IDLE_SCALE_DOWN_S = 1.5
MAX_WORKERS = 8

queue: deque = deque()
wake = asyncio.Event()
arrivals: deque = deque()
workers = {}
S = {"http": None, "ready": False, "last_active": 0.0}


async def worker_loop(wid):
    http = S["http"]
    me = workers[wid]
    while not me["retire"]:
        if not queue:
            wake.clear()
            if me["retire"]:
                break
            try:
                await asyncio.wait_for(wake.wait(), 0.2)
            except asyncio.TimeoutError:
                pass
            continue
        batch = [queue.popleft() for _ in range(min(MAX_BATCH, len(queue)))]
        me["busy"] = True
        try:
            async with http.post(f"{CLOUD}/v1/workers/{wid}/infer",
                                 json={"inputs": [b[0] for b in batch]}) as r:
                if r.status != 200:
                    raise RuntimeError(f"infer {r.status}")
                outs = (await r.json())["outputs"]
            for (_, fut), o in zip(batch, outs):
                if not fut.done():
                    fut.set_result(o)
            S["last_active"] = time.monotonic()
        except Exception:
            queue.extendleft(reversed(batch))
            wake.set()
            await asyncio.sleep(0.05)
        finally:
            me["busy"] = False
    workers.pop(wid, None)
    try:
        await http.delete(f"{CLOUD}/v1/workers/{wid}")
    except Exception:
        pass


async def launch_one_blocking():
    """Creates a single worker and waits until it is ready before returning."""
    async with S["http"].post(f"{CLOUD}/v1/workers") as r:
        if r.status != 201:
            return
        w = await r.json()
    wid = w["id"]
    while True:
        async with S["http"].get(f"{CLOUD}/v1/workers/{wid}") as r:
            if r.status != 200:
                return
            if (await r.json())["state"] == "ready":
                break
        await asyncio.sleep(0.2)
    workers[wid] = {"retire": False, "busy": False}
    workers[wid]["task"] = asyncio.create_task(worker_loop(wid))
    wake.set()


async def scaler():
    while True:
        await asyncio.sleep(0.25)
        now = time.monotonic()
        while arrivals and arrivals[0] < now - WINDOW_S:
            arrivals.popleft()
        active = [w for w, v in workers.items() if not v["retire"]]
        rate = len(arrivals) / WINDOW_S
        want = 0
        if queue:
            want = max(1, math.ceil(rate / PER_WORKER_RPS))
            if len(queue) > 64:
                want = max(want, 2)
        want = min(want, MAX_WORKERS)
        if want > len(active):
            # Serial launch bug: blocks until one worker finishes cold start before starting the next.
            await launch_one_blocking()
            continue
        any_busy = any(v["busy"] for v in workers.values())
        if not queue and not any_busy and workers:
            if now - S["last_active"] >= IDLE_SCALE_DOWN_S:
                for v in workers.values():
                    v["retire"] = True
                wake.set()


async def startup(app):
    S["http"] = aiohttp.ClientSession(headers=HEADERS)
    S["ready"] = True
    app["scaler"] = asyncio.create_task(scaler())


async def healthz(_):
    return web.json_response({"ok": S["ready"]}, status=200 if S["ready"] else 503)


async def predict(req):
    body = await req.json()
    fut = asyncio.get_running_loop().create_future()
    now = time.monotonic()
    S["last_active"] = now
    arrivals.append(now)
    queue.append((body["input"], fut))
    wake.set()
    return web.json_response({"id": body.get("id"), "output": await fut})


app = web.Application()
app.on_startup.append(startup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
