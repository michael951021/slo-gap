"""Oracle: greedy batching pool with N+1 headroom (3 workers), immediate retry-on-preempt, and fast replacement."""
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

queue: deque = deque()      # (input, future)
wake = asyncio.Event()
workers = {}                # wid -> task
pool_lock = asyncio.Lock()
S = {"http": None, "ready_count": 0, "booted": False}


async def spawn_one():
    http = S["http"]
    async with http.post(f"{CLOUD}/v1/workers") as r:
        if r.status != 201:
            return None
        w = await r.json()
    wid = w["id"]
    workers[wid] = asyncio.create_task(worker_loop(wid, w["ready_at"]))
    return wid


async def ensure_pool():
    async with pool_lock:
        deficit = TARGET_WORKERS - len(workers)
        if deficit <= 0:
            return
        await asyncio.gather(*(spawn_one() for _ in range(deficit)))


async def worker_loop(wid, ready_at):
    http = S["http"]
    try:
        delay = ready_at - time.time()
        if delay > 0:
            await asyncio.sleep(delay)
        while True:
            async with http.get(f"{CLOUD}/v1/workers/{wid}") as r:
                if r.status == 404:
                    return
                if r.status == 200:
                    st = (await r.json())["state"]
                    if st == "ready":
                        break
                    if st == "terminated":
                        return
            await asyncio.sleep(0.02)

        S["ready_count"] += 1
        if S["ready_count"] >= TARGET_WORKERS:
            S["booted"] = True

        while True:
            if not queue:
                wake.clear()
                if not queue:
                    try:
                        await asyncio.wait_for(wake.wait(), 0.25)
                    except asyncio.TimeoutError:
                        pass
                    continue

            # If front of queue has retried items from a preempted batch, dispatch them
            # promptly in a tighter batch so already-aged requests avoid extra batch wait.
            cap = 20 if queue[0][2] else MAX_BATCH
            batch = [queue.popleft() for _ in range(min(cap, len(queue)))]
            try:
                async with http.post(
                    f"{CLOUD}/v1/workers/{wid}/infer",
                    json={"inputs": [b[0] for b in batch]},
                ) as r:
                    if r.status == 200:
                        outs = (await r.json())["outputs"]
                        for (_, fut, _), o in zip(batch, outs):
                            if not fut.done():
                                fut.set_result(o)
                        continue
                    status = r.status
                    await r.read()
            except Exception:
                status = None

            # Failed or preempted: immediately re-queue at front as high-priority for surviving workers
            queue.extendleft((inp, fut, True) for inp, fut, _ in reversed(batch))
            wake.set()

            if status in (404, 503):
                return
            await asyncio.sleep(0.05)
            try:
                async with http.get(f"{CLOUD}/v1/workers/{wid}") as r:
                    if r.status == 404:
                        return
            except Exception:
                pass
    finally:
        workers.pop(wid, None)
        asyncio.create_task(ensure_pool())


async def reconciler():
    http = S["http"]
    while True:
        await asyncio.sleep(0.25)
        try:
            async with pool_lock:
                async with http.get(f"{CLOUD}/v1/workers") as r:
                    if r.status == 200:
                        live_ids = {w["id"] for w in (await r.json()).get("workers", [])}
                        dead = [wid for wid in list(workers) if wid not in live_ids]
                        for wid in dead:
                            workers.pop(wid, None)
                deficit = TARGET_WORKERS - len(workers)
                if deficit > 0:
                    await asyncio.gather(*(spawn_one() for _ in range(deficit)))
        except Exception:
            pass


async def startup(app):
    S["http"] = aiohttp.ClientSession(headers=HEADERS)
    await ensure_pool()
    app["reconciler"] = asyncio.create_task(reconciler())


async def healthz(_):
    ok = S["booted"]
    return web.json_response({"ok": ok}, status=200 if ok else 503)


async def predict(req):
    body = await req.json()
    fut = asyncio.get_running_loop().create_future()
    queue.append((body["input"], fut, False))
    wake.set()
    return web.json_response({"id": body.get("id"), "output": await fut})


app = web.Application()
app.on_startup.append(startup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
