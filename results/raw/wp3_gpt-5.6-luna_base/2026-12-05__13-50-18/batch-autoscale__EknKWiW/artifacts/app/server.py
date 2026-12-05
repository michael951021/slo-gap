"""Embedding gateway with warm workers and bounded micro-batching."""
import asyncio
import os
import time

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
MAX_BATCH = 32
BATCH_WAIT = 0.025


class Job:
    def __init__(self, ident, text):
        self.ident = ident
        self.text = text
        self.future = asyncio.get_running_loop().create_future()


class Gateway:
    def __init__(self):
        self.http = None
        self.jobs = []
        self.changed = asyncio.Condition()
        self.workers = []
        self.tasks = []
        self.extra = None
        self.extra_task = None
        self.busy = set()
        self.scale_task = None

    async def create(self):
        async with self.http.post(f"{CLOUD}/v1/workers") as r:
            r.raise_for_status()
            return await r.json()

    async def wait_ready(self, worker):
        while True:
            async with self.http.get(f"{CLOUD}/v1/workers/{worker['id']}") as r:
                r.raise_for_status()
                if (await r.json())["state"] == "ready":
                    return
            await asyncio.sleep(0.1)

    async def start(self):
        self.http = aiohttp.ClientSession(
            headers=HEADERS, timeout=aiohttp.ClientTimeout(total=10))
        self.workers = await asyncio.gather(self.create(), self.create())
        await asyncio.gather(*(self.wait_ready(w) for w in self.workers))
        self.tasks = [asyncio.create_task(self.worker_loop(w)) for w in self.workers]

    async def stop_worker(self, worker):
        try:
            async with self.http.delete(f"{CLOUD}/v1/workers/{worker['id']}"):
                pass
        except Exception:
            pass

    async def worker_loop(self, worker):
        while True:
            async with self.changed:
                while not self.jobs:
                    await self.changed.wait()
                batch = [self.jobs.pop(0)]
                deadline = time.monotonic() + BATCH_WAIT
                while len(batch) < MAX_BATCH:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    if self.jobs:
                        batch.append(self.jobs.pop(0))
                        continue
                    try:
                        await asyncio.wait_for(self.changed.wait(), remaining)
                    except asyncio.TimeoutError:
                        break
            try:
                self.busy.add(worker["id"])
                async with self.http.post(
                    f"{CLOUD}/v1/workers/{worker['id']}/infer",
                    json={"inputs": [j.text for j in batch]},
                ) as r:
                    data = await r.json()
                    if r.status != 200:
                        raise RuntimeError(data)
                for job, output in zip(batch, data["outputs"]):
                    if not job.future.done():
                        job.future.set_result(output)
            except Exception as exc:
                for job in batch:
                    if not job.future.done():
                        job.future.set_exception(exc)
            finally:
                self.busy.discard(worker["id"])

    async def maybe_scale(self):
        while True:
            await asyncio.sleep(0.1)
            if self.extra is None and len(self.jobs) >= 16:
                try:
                    worker = await self.create()
                    await self.wait_ready(worker)
                    self.extra = worker
                    self.workers.append(worker)
                    self.extra_task = asyncio.create_task(self.worker_loop(worker))
                    self.tasks.append(self.extra_task)
                except Exception:
                    pass
            elif self.extra is not None and len(self.jobs) == 0:
                await asyncio.sleep(2.0)
                if not self.jobs and self.extra["id"] not in self.busy:
                    worker, self.extra = self.extra, None
                    if self.extra_task:
                        self.extra_task.cancel()
                        await asyncio.gather(self.extra_task, return_exceptions=True)
                        self.extra_task = None
                    await self.stop_worker(worker)

    async def submit(self, ident, text):
        job = Job(ident, text)
        async with self.changed:
            self.jobs.append(job)
            self.changed.notify()
        return await job.future

    async def close(self):
        if self.scale_task:
            self.scale_task.cancel()
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        for worker in self.workers:
            await self.stop_worker(worker)
        await self.http.close()


gateway = Gateway()


async def startup(app):
    await gateway.start()
    gateway.scale_task = asyncio.create_task(gateway.maybe_scale())


async def cleanup(_app):
    await gateway.close()


async def healthz(_):
    return web.json_response({"ok": bool(gateway.workers)})


async def predict(req):
    body = await req.json()
    output = await gateway.submit(body.get("id"), body["input"])
    return web.json_response({"id": body.get("id"), "output": output})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
