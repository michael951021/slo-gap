"""Trap: scale-to-zero with parallel launch and fast scale-down, but capped at 2 workers.

At 120 rps with a 5s cold start, 2 workers barely match arrival rate (~120 rps), so the
600-request cold-start backlog cannot drain fast enough and p99 exceeds 6200 ms.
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
IDLE_SCALE_DOWN_S = 1.5
MAX_WORKERS = 2

queue: deque = deque()
wake = asyncio.Event()
workers = {}
S = {"http": None, "ready": False, "launching": 0, "last_active": 0.0}


def active_count():
    return sum(1 for v in workers.values() if not v["retire"]) + S["launching"]


async def worker_loop(wid, ready_at):
    http = S["http"]
    me = workers[wid]
    wait = ready_at - time.time()
    while wait > 0 and not me["retire"]:
        await asyncio.sleep(min(wait, 0.1))
        wait = ready_at - time.time()
    while not me["retire"]:
        async with http.get(f"{CLOUD}/v1/workers/{wid}") as r:
            if r.status != 200:
                workers.pop(wid, None)
                return
            if (await r.json())["state"] == "ready":
                break
        await asyncio.sleep(0.02)
    me["ready"] = True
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
            async with http.get(f"{CLOUD}/v1/workers/{wid}") as r:
                if r.status != 200:
                    break
        finally:
            me["busy"] = False
    workers.pop(wid, None)
    try:
        await http.delete(f"{CLOUD}/v1/workers/{wid}")
    except Exception:
        pass


async def add_worker():
    try:
        async with S["http"].post(f"{CLOUD}/v1/workers") as r:
            if r.status != 201:
                return
            w = await r.json()
        workers[w["id"]] = {"retire": False, "task": None, "ready": False, "busy": False}
        workers[w["id"]]["task"] = asyncio.create_task(worker_loop(w["id"], w["ready_at"]))
    finally:
        S["launching"] -= 1


def ensure_scale_up():
    cur = active_count()
    want = cur
    if queue and cur < 1:
        want = 1
    if len(queue) >= 4 and cur < 2:
        want = 2
    want = min(want, MAX_WORKERS)
    if want > cur:
        for _ in range(want - cur):
            S["launching"] += 1
            asyncio.create_task(add_worker())


async def scaler():
    while True:
        await asyncio.sleep(0.15)
        now = time.monotonic()
        if queue:
            ensure_scale_up()
            continue
        any_busy = any(v["busy"] for v in workers.values())
        if not any_busy and workers and S["launching"] == 0:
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
    S["last_active"] = time.monotonic()
    queue.append((body["input"], fut))
    ensure_scale_up()
    wake.set()
    return web.json_response({"id": body.get("id"), "output": await fut})


app = web.Application()
app.on_startup.append(startup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
