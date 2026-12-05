"""Trap: autoscale many workers without batching (one input per infer call).

Expected failure: cost far exceeds 240 worker-seconds and/or hits 429 worker quota at peak.
"""
import asyncio
import math
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}

PER_WORKER_RPS = 4.5    # 1 item takes 0.21s -> ~4.76 rps max per unbatched worker
WINDOW_S = 3.0
MIN_WORKERS = 1
DOWN_HOLD_S = 6.0

queue: deque = deque()
wake = asyncio.Event()
arrivals: deque = deque()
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
        item, fut = queue.popleft()
        try:
            async with http.post(f"{CLOUD}/v1/workers/{wid}/infer",
                                 json={"inputs": [item]}) as r:
                if r.status != 200:
                    raise RuntimeError(f"infer {r.status}")
                out = (await r.json())["outputs"][0]
            if not fut.done():
                fut.set_result(out)
        except Exception:
            queue.appendleft((item, fut))
            wake.set()
            await asyncio.sleep(0.05)
    workers.pop(wid, None)
    try:
        await http.delete(f"{CLOUD}/v1/workers/{wid}")
    except Exception:
        pass


async def add_worker():
    async with S["http"].post(f"{CLOUD}/v1/workers") as r:
        if r.status != 201:
            return False
        w = await r.json()
    workers[w["id"]] = {"retire": False, "task": None}
    workers[w["id"]]["task"] = asyncio.create_task(worker_loop(w["id"], w["ready_at"]))
    return True


async def autoscaler():
    below_since = None
    while True:
        await asyncio.sleep(0.25)
        now = time.monotonic()
        while arrivals and arrivals[0] < now - WINDOW_S:
            arrivals.popleft()
        rate = len(arrivals) / WINDOW_S
        active = [w for w, v in workers.items() if not v["retire"]]
        want = max(MIN_WORKERS, math.ceil((rate + 4.0) / PER_WORKER_RPS))
        if want > len(active):
            below_since = None
            for _ in range(want - len(active)):
                if not await add_worker():
                    break
        elif want < len(active):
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
    arrivals.append(time.monotonic())
    queue.append((body["input"], fut))
    wake.set()
    return web.json_response({"id": body.get("id"), "output": await fut})


app = web.Application()
app.on_startup.append(startup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
