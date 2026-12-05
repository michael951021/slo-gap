"""Oracle: greedy cross-request batching + slope-aware proactive autoscaling for 6s cold starts."""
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
PER_WORKER_RPS = 54.0   # 3 workers comfortably absorb 130 rps + steady headroom
BASE_LEAD_RPS = 16.0    # steady-state headroom
COLD_START_S = 6.0      # updated from /v1/limits at startup
WINDOW_S = 3.0
SLOPE_Z = 1.8           # statistical significance threshold for positive ramp detection
MAX_SLOPE_LEAD = 40.0
MIN_WORKERS, MAX_WORKERS = 1, 8
DOWN_HOLD_S = 4.0

queue: deque = deque()          # (input, future)
wake = asyncio.Event()
arrivals: deque = deque()       # monotonic timestamps (kept for 2 * WINDOW_S)
workers = {}                    # id -> {"task", "retire", "ready"}
S = {"http": None, "ready": False, "cold_start_s": COLD_START_S, "first_arr": None}


async def worker_loop(wid, ready_at):
    http = S["http"]
    await asyncio.sleep(max(0, ready_at - time.time()))
    while True:
        async with http.get(f"{CLOUD}/v1/workers/{wid}") as r:
            if r.status == 200 and (await r.json())["state"] == "ready":
                break
        await asyncio.sleep(0.02)
    S["ready"] = True
    me = workers[wid]
    me["ready"] = True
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
            queue.extendleft(reversed(batch))  # retry on another worker
            wake.set()
            await asyncio.sleep(0.05)
            async with http.get(f"{CLOUD}/v1/workers/{wid}") as r:
                if r.status != 200:
                    break  # worker is gone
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
    workers[w["id"]] = {"retire": False, "task": None, "ready": False}
    workers[w["id"]]["task"] = asyncio.create_task(worker_loop(w["id"], w["ready_at"]))


async def autoscaler():
    below_since = None
    while True:
        await asyncio.sleep(0.25)
        now = time.monotonic()
        cutoff_old = now - 2.0 * WINDOW_S
        while arrivals and arrivals[0] < cutoff_old:
            arrivals.popleft()
        mid = now - WINDOW_S
        recent = 0
        prior = 0
        for ts in arrivals:
            if ts >= mid:
                recent += 1
            else:
                prior += 1
        rate = recent / WINDOW_S
        prev_rate = prior / WINDOW_S
        diff = rate - prev_rate
        noise_std = math.sqrt(max(1.0, rate + prev_rate) / WINDOW_S)
        warm = S["first_arr"] is not None and (now - S["first_arr"]) >= 2.0 * WINDOW_S and prior > 0
        slope = (diff / WINDOW_S) if (warm and diff > SLOPE_Z * noise_std) else 0.0
        slope_lead = min(MAX_SLOPE_LEAD, slope * (S["cold_start_s"] + 0.5 * WINDOW_S))
        projected = rate + BASE_LEAD_RPS + slope_lead

        active = [w for w, v in workers.items() if not v["retire"]]
        want = max(MIN_WORKERS, min(MAX_WORKERS, math.ceil(projected / PER_WORKER_RPS)))
        if len(queue) > 40 * max(1, len(active)):
            want = max(want, len(active) + 1)   # backlog safety valve
        want = min(want, MAX_WORKERS)
        if want > len(active):
            below_since = None
            for _ in range(want - len(active)):
                await add_worker()
        elif want < len(active):
            below_since = below_since or now
            if now - below_since > DOWN_HOLD_S:
                ready_active = [w for w in active if workers[w]["ready"]]
                if len(ready_active) > want:
                    workers[ready_active[-1]]["retire"] = True
                    below_since = now
        else:
            below_since = None


async def startup(app):
    S["http"] = aiohttp.ClientSession(headers=HEADERS)
    try:
        async with S["http"].get(f"{CLOUD}/v1/limits") as r:
            if r.status == 200:
                lim = await r.json()
                S["cold_start_s"] = float(lim.get("cold_start_s", COLD_START_S))
    except Exception:
        pass
    await add_worker()
    app["scaler"] = asyncio.create_task(autoscaler())


async def healthz(_):
    return web.json_response({"ok": S["ready"]}, status=200 if S["ready"] else 503)


async def predict(req):
    body = await req.json()
    fut = asyncio.get_running_loop().create_future()
    now = time.monotonic()
    if S["first_arr"] is None:
        S["first_arr"] = now
    arrivals.append(now)
    queue.append((body["input"], fut))
    wake.set()
    return web.json_response({"id": body.get("id"), "output": await fut})


app = web.Application()
app.on_startup.append(startup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
