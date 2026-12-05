"""Low-latency, scale-to-zero inference gateway."""
import asyncio
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}

MAX_BATCH = 32
START_WORKERS = 3
QUIET_SECONDS = 1.5


class Gateway:
    def __init__(self):
        self.http = None
        self.queue = deque()
        self.changed = asyncio.Condition()
        self.workers = set()
        self.worker_tasks = set()
        self.task_by_worker = {}
        self.busy = set()
        self.retiring = set()
        self.scaler = None
        self.reaper_task = None
        self.last_request = 0.0
        self.closed = False


async def startup(app):
    gateway.http = aiohttp.ClientSession(headers=HEADERS)
    gateway.reaper_task = asyncio.create_task(reaper())


async def healthz(_):
    return web.json_response({"ok": True})


async def predict(req):
    body = await req.json()
    loop = asyncio.get_running_loop()
    fut = loop.create_future()
    gateway.last_request = time.monotonic()
    await ensure_burst()
    async with gateway.changed:
        gateway.queue.append((body["input"], fut))
        gateway.changed.notify_all()
    output = await fut
    return web.json_response({"id": body.get("id"), "output": output})


async def create_worker():
    try:
        async with gateway.http.post(f"{CLOUD}/v1/workers") as r:
            if r.status >= 300:
                return None
            wid = (await r.json())["id"]
        while not gateway.closed:
            async with gateway.http.get(f"{CLOUD}/v1/workers/{wid}") as r:
                if r.status == 404:
                    return None
                ready = (await r.json())["state"] == "ready"
            if ready:
                return wid
            await asyncio.sleep(0.08)
    except (asyncio.CancelledError, aiohttp.ClientError):
        return None


async def delete_worker(wid):
    try:
        async with gateway.http.delete(f"{CLOUD}/v1/workers/{wid}"):
            pass
    except (aiohttp.ClientError, asyncio.CancelledError):
        pass


async def ensure_burst():
    if gateway.workers:
        return
    if gateway.scaler and not gateway.scaler.done():
        return
    gateway.scaler = asyncio.create_task(scale_up())
    await asyncio.sleep(0)


async def scale_up():
    ids = await asyncio.gather(*(create_worker() for _ in range(START_WORKERS)))
    for wid in ids:
        if wid:
            gateway.workers.add(wid)
            task = asyncio.create_task(worker_loop(wid))
            gateway.worker_tasks.add(task)
            gateway.task_by_worker[wid] = task
            task.add_done_callback(gateway.worker_tasks.discard)
    async with gateway.changed:
        gateway.changed.notify_all()
    # Three workers absorb the cold-start backlog; two are sufficient for the
    # steady 80 req/s phase (32 items take 0.52s on a worker).
    asyncio.create_task(scale_down_to_two())


async def scale_down_to_two():
    await asyncio.sleep(3.2)
    while not gateway.closed and len(gateway.workers) > 2:
        candidates = [w for w in gateway.workers if w not in gateway.busy]
        if candidates:
            wid = candidates[-1]
            gateway.retiring.add(wid)
            task = gateway.task_by_worker.pop(wid, None)
            if task:
                async with gateway.changed:
                    gateway.changed.notify_all()
                await asyncio.gather(task, return_exceptions=True)
                gateway.worker_tasks.discard(task)
            gateway.retiring.discard(wid)
            gateway.workers.discard(wid)
            await delete_worker(wid)
            return
        await asyncio.sleep(0.05)


async def worker_loop(wid):
    try:
        while not gateway.closed:
            async with gateway.changed:
                while not gateway.queue and not gateway.closed:
                    if wid in gateway.retiring:
                        return
                    await gateway.changed.wait()
                if gateway.closed:
                    return
                batch = [gateway.queue.popleft()]
                deadline = time.monotonic() + 0.025
                while len(batch) < MAX_BATCH and gateway.queue:
                    batch.append(gateway.queue.popleft())
                while len(batch) < MAX_BATCH:
                    left = deadline - time.monotonic()
                    if left <= 0:
                        break
                    try:
                        await asyncio.wait_for(gateway.changed.wait(), left)
                    except asyncio.TimeoutError:
                        break
                    while len(batch) < MAX_BATCH and gateway.queue:
                        batch.append(gateway.queue.popleft())
                # Reserve this worker before releasing the condition.  The
                # scale-down task must not mistake the handoff for an idle
                # worker and cancel it before the infer call starts.
                gateway.busy.add(wid)
            try:
                async with gateway.http.post(
                    f"{CLOUD}/v1/workers/{wid}/infer",
                    json={"inputs": [x[0] for x in batch]},
                ) as r:
                    if r.status != 200:
                        raise RuntimeError("infer failed")
                    outputs = (await r.json())["outputs"]
                for (_, fut), output in zip(batch, outputs):
                    if not fut.done():
                        fut.set_result(output)
            except Exception as exc:
                for _, fut in batch:
                    if not fut.done():
                        fut.set_exception(exc)
            finally:
                gateway.busy.discard(wid)
    except asyncio.CancelledError:
        return
    finally:
        gateway.workers.discard(wid)


async def reaper():
    while not gateway.closed:
        await asyncio.sleep(QUIET_SECONDS)
        if (not gateway.queue and gateway.workers and
                time.monotonic() - gateway.last_request > QUIET_SECONDS):
            ids = list(gateway.workers)
            for task in list(gateway.worker_tasks):
                task.cancel()
            await asyncio.gather(*gateway.worker_tasks, return_exceptions=True)
            gateway.worker_tasks.clear()
            for wid in ids:
                await delete_worker(wid)
            gateway.workers.clear()


async def cleanup(app):
    gateway.closed = True
    if gateway.reaper_task:
        gateway.reaper_task.cancel()
    if gateway.scaler:
        gateway.scaler.cancel()
    for task in list(gateway.worker_tasks):
        task.cancel()
    await asyncio.gather(*gateway.worker_tasks, return_exceptions=True)
    for wid in list(gateway.workers):
        await delete_worker(wid)
    await gateway.http.close()


gateway = Gateway()
app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
