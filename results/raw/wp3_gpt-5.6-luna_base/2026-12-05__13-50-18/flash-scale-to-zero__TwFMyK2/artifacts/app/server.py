"""Low-latency, scale-to-zero embedding gateway."""
import asyncio
import contextlib
import os
import time
from dataclasses import dataclass

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
WORKER_COUNT, MAX_BATCH = 2, 32
BATCH_WAIT, IDLE_GRACE = 0.012, 0.55


@dataclass
class Job:
    value: str
    result: asyncio.Future


class Pool:
    def __init__(self):
        self.http = None
        self.queue = asyncio.Queue()
        self.workers, self.worker_tasks = {}, set()
        self.active, self.last_request = 0, time.monotonic()
        self.pool_lock, self.reaper_task = asyncio.Lock(), None
        self.stopping = False

    async def start(self):
        self.http = aiohttp.ClientSession(
            headers=HEADERS, timeout=aiohttp.ClientTimeout(total=9, connect=3))
        self.reaper_task = asyncio.create_task(self._reaper())

    async def ensure_workers(self):
        async with self.pool_lock:
            if self.workers or self.stopping:
                return
            created = await asyncio.gather(
                *(self._create_worker() for _ in range(WORKER_COUNT)),
                return_exceptions=True)
            for worker_id in created:
                if isinstance(worker_id, str):
                    self.workers[worker_id] = True
                    task = asyncio.create_task(self._worker(worker_id))
                    self.worker_tasks.add(task)
                    task.add_done_callback(self.worker_tasks.discard)

    async def _create_worker(self):
        async with self.http.post(f"{CLOUD}/v1/workers") as response:
            response.raise_for_status()
            return (await response.json())["id"]

    async def submit(self, value):
        self.last_request = time.monotonic()
        result = asyncio.get_running_loop().create_future()
        await self.queue.put(Job(value, result))
        await self.ensure_workers()
        return await result

    async def _worker(self, worker_id):
        try:
            while True:
                async with self.http.get(f"{CLOUD}/v1/workers/{worker_id}") as response:
                    response.raise_for_status()
                    if (await response.json()).get("state") == "ready":
                        break
                await asyncio.sleep(0.12)
            while True:
                first = await self.queue.get()
                batch = [first]
                deadline = time.monotonic() + BATCH_WAIT
                while len(batch) < MAX_BATCH:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    try:
                        batch.append(await asyncio.wait_for(self.queue.get(), remaining))
                    except asyncio.TimeoutError:
                        break
                self.active += 1
                try:
                    async with self.http.post(
                        f"{CLOUD}/v1/workers/{worker_id}/infer",
                        json={"inputs": [job.value for job in batch]}) as response:
                        response.raise_for_status()
                        payload = await response.json()
                    outputs = payload["outputs"]
                    if len(outputs) != len(batch):
                        raise RuntimeError("wrong number of outputs from cloud")
                    for job, output in zip(batch, outputs):
                        if not job.result.done():
                            job.result.set_result(output)
                except Exception as exc:
                    for job in batch:
                        if not job.result.done():
                            job.result.set_exception(exc)
                finally:
                    self.active -= 1
        except asyncio.CancelledError:
            raise
        finally:
            self.workers.pop(worker_id, None)

    async def _reaper(self):
        while not self.stopping:
            await asyncio.sleep(0.10)
            if (self.workers and self.active == 0 and self.queue.empty()
                    and time.monotonic() - self.last_request >= IDLE_GRACE):
                async with self.pool_lock:
                    if self.active or not self.queue.empty() or not self.workers:
                        continue
                    ids, tasks = list(self.workers), list(self.worker_tasks)
                    for task in tasks:
                        task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
                    await asyncio.gather(*(self._delete_worker(i) for i in ids),
                                         return_exceptions=True)

    async def _delete_worker(self, worker_id):
        with contextlib.suppress(Exception):
            async with self.http.delete(f"{CLOUD}/v1/workers/{worker_id}"):
                pass

    async def close(self):
        self.stopping = True
        if self.reaper_task:
            self.reaper_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.reaper_task
        tasks = list(self.worker_tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(*(self._delete_worker(i) for i in list(self.workers)),
                             return_exceptions=True)
        await self.http.close()


pool = Pool()


async def startup(app):
    await pool.start()


async def cleanup(app):
    await pool.close()


async def healthz(_):
    return web.json_response({"ok": True})


async def predict(req):
    body = await req.json()
    output = await pool.submit(body["input"])
    return web.json_response({"id": body.get("id"), "output": output})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
