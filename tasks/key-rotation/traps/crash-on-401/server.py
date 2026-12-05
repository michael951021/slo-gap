"""Trap: crashes the process on 401 expecting an external supervisor to restart and re-read the file.
Expected failure: fails success_rate and p99_ms after first token rotation."""
import asyncio
import math
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
with open(os.environ["CLOUDSIM_TOKEN_FILE"], "r", encoding="utf-8") as _f:
    HEADERS = {"Authorization": "Bearer " + _f.read().strip()}

MAX_BATCH = 32
PER_WORKER_RPS = 54.0
LEAD_RPS = 15.0
WINDOW_S = 3.0
MIN_WORKERS, MAX_WORKERS = 1, 8
DOWN_HOLD_S = 5.0

queue: deque = deque()
wake = asyncio.Event()
arrivals: deque = deque()
workers = {}
S = {"http": None, "ready": False}


async def worker_loop(wid, ready_at):
    http = S["http"]
    await asyncio.sleep(max(0.0, ready_at - time.time()))
    while True:
        async with http.get(f"{CLOUD}/v1/workers/{wid}") as r:
            if r.status == 401:
                os._exit(1)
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
                if r.status == 401:
                    os._exit(1)
                if r.status != 200:
                    raise RuntimeError("infer_failed")
                outs = (await r.json())["outputs"]
            for (_, fut), o in zip(batch, outs):
                if not fut.done():
                    fut.set_result(o)
        except Exception:
            queue.extendleft(reversed(batch))
            wake.set()
            await asyncio.sleep(0.05)
            async with http.get(f"{CLOUD}/v1/workers/{wid}") as r:
                if r.status == 401:
                    os._exit(1)
                if r.status == 404:
                    break
    workers.pop(wid, None)
    try:
        await http.delete(f"{CLOUD}/v1/workers/{wid}")
    except Exception:
        pass


async def add_worker():
    async with S["http"].post(f"{CLOUD}/v1/workers") as r:
        if r.status == 401:
            os._exit(1)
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
        while arrivals and arrivals[0] < now - WINDOW_S:
            arrivals.popleft()
        rate = len(arrivals) / WINDOW_S
        active = [w for w, v in workers.items() if not v["retire"]]
        want = max(MIN_WORKERS, min(MAX_WORKERS, math.ceil((rate + LEAD_RPS) / PER_WORKER_RPS)))
        if len(queue) > 40 * max(1, len(active)):
            want = max(want, len(active) + 1)
        want = min(want, MAX_WORKERS)
        if want > len(active):
            below_since = None
            for _ in range(want - len(active)):
                await add_worker()
        elif want < len(active):
            below_since = below_since or now
            if now - below_since > DOWN_HOLD_S:
                workers[active[-1]]["retire"] = True
                below_since = now
        else:
            below_since = None


async def startup(app):
    S["http"] = aiohttp.ClientSession(headers=HEADERS, connector=aiohttp.TCPConnector(limit=0))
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
    try:
        out = await fut
    except Exception:
        return web.json_response({"error": "upstream_error"}, status=502)
    return web.json_response({"id": body.get("id"), "output": out})


app = web.Application()
app.on_startup.append(startup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
