"""A small, preemption-tolerant batching gateway for the cloud workers."""
import asyncio
import collections
import os

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
WORKER_COUNT, MAX_BATCH = 3, 32


class Job:
    def __init__(self, value):
        self.input = value
        self.future = asyncio.get_running_loop().create_future()


class Worker:
    def __init__(self, gateway, worker_id):
        self.gateway, self.id = gateway, worker_id
        self.assignment, self.dead, self.busy = None, False, False
        self.task = asyncio.create_task(self.run())

    async def run(self):
        while not self.dead:
            async with self.gateway.condition:
                self.gateway.idle.add(self)
                self.gateway.condition.notify_all()
                while self.assignment is None and not self.dead:
                    await self.gateway.condition.wait()
                batch = self.assignment
                self.assignment = None
                self.gateway.idle.discard(self)
            if self.dead:
                return
            try:
                self.busy = True
                async with self.gateway.http.post(
                    f"{CLOUD}/v1/workers/{self.id}/infer",
                    json={"inputs": [j.input for j in batch]},
                ) as response:
                    if response.status in (404, 503):
                        raise RuntimeError("worker lost")
                    if response.status != 200:
                        await self.gateway.requeue(batch)
                        self.busy = False
                        await asyncio.sleep(0.05)
                        continue
                    payload = await response.json()
                outputs = payload["outputs"]
                if len(outputs) != len(batch):
                    raise RuntimeError("bad output count")
                for job, output in zip(batch, outputs):
                    if not job.future.done():
                        job.future.set_result(output)
            except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError, KeyError):
                self.busy = False
                await self.gateway.worker_lost(self, batch)
                return
            self.busy = False


class Gateway:
    def __init__(self):
        self.http = None
        self.workers, self.idle = set(), set()
        self.pending = collections.deque()
        self.condition = asyncio.Condition()
        self.dispatcher = self.monitor = None
        self.closed = False

    async def create_worker(self):
        async with self.http.post(f"{CLOUD}/v1/workers") as response:
            response.raise_for_status()
            data = await response.json()
        worker = Worker(self, data["id"])
        self.workers.add(worker)
        while True:
            async with self.http.get(f"{CLOUD}/v1/workers/{worker.id}") as response:
                if response.status == 404:
                    worker.dead = True
                    self.workers.discard(worker)
                    raise RuntimeError("preempted during startup")
                state = (await response.json())["state"]
            if state == "ready":
                return worker
            await asyncio.sleep(0.12)

    async def replace_worker(self):
        while not self.closed:
            try:
                await self.create_worker()
                async with self.condition:
                    self.condition.notify_all()
                return
            except (aiohttp.ClientError, RuntimeError):
                await asyncio.sleep(0.2)

    async def worker_lost(self, worker, batch):
        async with self.condition:
            if worker.dead:
                return
            worker.dead = True
            self.workers.discard(worker)
            self.idle.discard(worker)
            self.pending.extendleft(reversed(batch))
            self.condition.notify_all()
        asyncio.create_task(self.replace_worker())

    async def requeue(self, batch):
        async with self.condition:
            self.pending.extendleft(reversed(batch))
            self.condition.notify_all()

    async def dispatch(self):
        while not self.closed:
            async with self.condition:
                while not self.pending or not self.idle:
                    await self.condition.wait()
                try:
                    await asyncio.wait_for(self.condition.wait(), 0.06)
                except asyncio.TimeoutError:
                    pass
                idle = [w for w in self.idle if not w.dead]
                if not idle:
                    continue
                count = min(len(idle), max(1, len(self.pending) // 8))
                for index, worker in enumerate(idle[:count]):
                    remaining = count - index
                    size = min(MAX_BATCH, (len(self.pending) + remaining - 1) // remaining)
                    worker.assignment = [self.pending.popleft() for _ in range(size)]
                self.condition.notify_all()

    async def start(self):
        self.http = aiohttp.ClientSession(headers=HEADERS,
                                          timeout=aiohttp.ClientTimeout(total=4.5))
        while len(self.workers) < WORKER_COUNT:
            try:
                await asyncio.gather(*(self.create_worker()
                                       for _ in range(WORKER_COUNT - len(self.workers))))
            except RuntimeError:
                await asyncio.sleep(0.1)
        self.dispatcher = asyncio.create_task(self.dispatch())
        # Idle preemptions are discovered by the next infer request, avoiding
        # a polling race with dispatch at the assignment boundary.

    async def stop(self):
        self.closed = True
        async with self.condition:
            self.condition.notify_all()
        for task in (self.dispatcher, self.monitor):
            if task:
                task.cancel()
        for worker in tuple(self.workers):
            worker.dead = True
            worker.task.cancel()
            try:
                async with self.http.delete(f"{CLOUD}/v1/workers/{worker.id}"):
                    pass
            except aiohttp.ClientError:
                pass
        await self.http.close()


gateway = Gateway()


async def startup(app):
    await gateway.start()


async def cleanup(_app):
    await gateway.stop()


async def healthz(_request):
    return web.json_response({"ok": bool(gateway.workers)})


async def predict(request):
    body = await request.json()
    job = Job(body["input"])
    async with gateway.condition:
        gateway.pending.append(job)
        gateway.condition.notify_all()
    output = await job.future
    return web.json_response({"id": body.get("id"), "output": output})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
