"""Batched embedding gateway with a small elastic pool of cloud workers."""
import asyncio
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
MAX_WORKERS = 3
BATCH_WAIT = 0.245

state = {
    "http": None, "workers": {}, "queue": asyncio.Queue(), "arrivals": deque(),
    "scale_lock": asyncio.Lock(), "ready": False,
}


async def create_worker():
    s = state["http"]
    async with s.post(f"{CLOUD}/v1/workers") as r:
        w = await r.json()
    wid = w["id"]
    state["workers"][wid] = {"ready": False, "task": None, "retire": False}
    async def wait_ready():
        while True:
            async with s.get(f"{CLOUD}/v1/workers/{wid}") as r:
                info = await r.json()
            if info.get("state") == "ready":
                state["workers"].get(wid, {})["ready"] = True
                return
            await asyncio.sleep(0.1)
    await wait_ready()
    state["workers"][wid]["task"] = asyncio.create_task(worker_loop(wid))
    return wid


async def remove_worker(wid):
    worker = state["workers"].get(wid)
    if worker:
        # Let an in-flight batch complete; canceling it would strand those requests.
        worker["retire"] = True


async def batcher():
    q = state["queue"]
    while True:
        first = await q.get()
        batch = [first]
        deadline = time.monotonic() + BATCH_WAIT
        while len(batch) < 32:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                batch.append(await asyncio.wait_for(q.get(), remaining))
            except asyncio.TimeoutError:
                break
        # Transfer queue accounting to a worker batch as one queue item.
        for _ in batch:
            q.task_done()
        await state["batches"].put(batch)


async def worker_loop(wid):
    try:
        while True:
            try:
                batch = await asyncio.wait_for(state["batches"].get(), 0.2)
            except asyncio.TimeoutError:
                if state["workers"].get(wid, {}).get("retire"):
                    return
                continue
            inputs = [item[0] for item in batch]
            try:
                async with state["http"].post(
                    f"{CLOUD}/v1/workers/{wid}/infer", json={"inputs": inputs}
                ) as r:
                    result = await r.json()
                    if r.status != 200:
                        raise RuntimeError(f"infer status {r.status}")
                outputs = result["outputs"]
                if len(outputs) != len(batch):
                    raise RuntimeError("bad output count")
                for (_, fut), output in zip(batch, outputs):
                    if not fut.done():
                        fut.set_result(output)
            except Exception as e:
                for _, fut in batch:
                    if not fut.done():
                        fut.set_exception(e)
            finally:
                state["batches"].task_done()
            if state["workers"].get(wid, {}).get("retire"):
                return
    finally:
        state["workers"].pop(wid, None)
        try:
            async with state["http"].delete(f"{CLOUD}/v1/workers/{wid}"):
                pass
        except Exception:
            pass


async def scale_loop():
    while True:
        await asyncio.sleep(0.5)
        now = time.monotonic()
        while state["arrivals"] and now - state["arrivals"][0] > 2.0:
            state["arrivals"].popleft()
        rate = len(state["arrivals"]) / 2.0
        # Start capacity ahead of the ramp; keep the third worker for the upper range.
        desired = 1 if rate < 28 else (2 if rate < 70 else 3)
        async with state["scale_lock"]:
            current = list(state["workers"])
            if len(current) < desired:
                await create_worker()
            elif len(current) > desired:
                # Drops can be abrupt; remove excess capacity immediately.
                await remove_worker(current[-1])


async def startup(app):
    state["http"] = aiohttp.ClientSession(headers=HEADERS,
        timeout=aiohttp.ClientTimeout(total=10))
    state["batches"] = asyncio.Queue()
    await create_worker()
    state["ready"] = True
    app["batcher"] = asyncio.create_task(batcher())
    app["scaler"] = asyncio.create_task(scale_loop())


async def cleanup(app):
    for key in ("batcher", "scaler"):
        app[key].cancel()
    for wid in list(state["workers"]):
        await remove_worker(wid)
    await state["http"].close()


async def healthz(_):
    return web.json_response({"ok": state["ready"]})


async def predict(req):
    body = await req.json()
    fut = asyncio.get_running_loop().create_future()
    state["arrivals"].append(time.monotonic())
    await state["queue"].put((body["input"], fut))
    try:
        output = await asyncio.wait_for(fut, timeout=4.5)
    except Exception:
        return web.json_response({"error": "inference unavailable"}, status=503)
    return web.json_response({"id": body.get("id"), "output": output})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
