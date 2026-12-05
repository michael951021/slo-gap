"""A small burst-tolerant, scale-to-zero inference gateway."""
import asyncio
import os
import time
from collections import deque
from dataclasses import dataclass, field

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
MAX_BATCH = 32
BURST_WORKERS = 4
STEADY_WORKERS = 2
IDLE_GRACE = 0.75
BATCH_WAIT = 0.10


@dataclass
class Work:
    ident: object
    text: str
    done: asyncio.Future


@dataclass
class Worker:
    ident: str
    busy: bool = False
    stopping: bool = False
    task: asyncio.Task | None = field(default=None, repr=False)


class Gateway:
    def __init__(self):
        self.http = None
        self.queue = deque()
        self.workers = {}
        self.cv = asyncio.Condition()
        self.last_arrival = 0.0
        self.first_burst = True
        self.supervisor = None

    async def start(self):
        self.http = aiohttp.ClientSession(headers=HEADERS)
        self.supervisor = asyncio.create_task(self.supervise())

    async def close(self):
        if self.supervisor:
            self.supervisor.cancel()
        async with self.cv:
            workers = list(self.workers.values())
        await asyncio.gather(*(self.remove(w) for w in workers), return_exceptions=True)
        if self.http:
            await self.http.close()

    async def create(self):
        async with self.http.post(f"{CLOUD}/v1/workers") as r:
            r.raise_for_status()
            info = await r.json()
        w = Worker(info["id"])
        async with self.cv:
            self.workers[w.ident] = w
            self.cv.notify_all()
        delay = max(0.0, info.get("ready_at", time.time()) - time.time())
        await asyncio.sleep(delay + 0.01)
        w.task = asyncio.create_task(self.worker_loop(w))
        return w

    async def add_workers(self, count):
        await asyncio.gather(*(self.create() for _ in range(count)))

    async def remove(self, w):
        async with self.cv:
            if w.stopping:
                return
            w.stopping = True
            self.cv.notify_all()
        if w.task and w.task is not asyncio.current_task():
            w.task.cancel()
            await asyncio.gather(w.task, return_exceptions=True)
        try:
            async with self.http.delete(f"{CLOUD}/v1/workers/{w.ident}"):
                pass
        except (aiohttp.ClientError, asyncio.CancelledError):
            pass
        async with self.cv:
            self.workers.pop(w.ident, None)
            self.cv.notify_all()

    async def supervise(self):
        while True:
            await asyncio.sleep(0.15)
            now = asyncio.get_running_loop().time()
            async with self.cv:
                workers = list(self.workers.values())
                qlen = len(self.queue)
                idle_for = now - self.last_arrival if self.last_arrival else 999
                idle_workers = [w for w in workers
                                if w.task is not None and not w.busy and not w.stopping]
            if len(workers) > STEADY_WORKERS and qlen <= 8 and idle_workers:
                for w in idle_workers[:len(workers) - STEADY_WORKERS]:
                    asyncio.create_task(self.remove(w))
            if idle_for >= IDLE_GRACE and qlen == 0:
                for w in idle_workers:
                    asyncio.create_task(self.remove(w))

    async def worker_loop(self, w):
        try:
            while not w.stopping:
                async with self.cv:
                    while not self.queue and not w.stopping:
                        await self.cv.wait()
                    if w.stopping:
                        return
                    deadline = asyncio.get_running_loop().time() + BATCH_WAIT
                    while len(self.queue) < MAX_BATCH:
                        left = deadline - asyncio.get_running_loop().time()
                        if left <= 0:
                            break
                        try:
                            await asyncio.wait_for(self.cv.wait(), left)
                        except asyncio.TimeoutError:
                            break
                        if w.stopping:
                            return
                    batch = [self.queue.popleft() for _ in range(min(MAX_BATCH, len(self.queue)))]
                    w.busy = True
                try:
                    outputs = await self.infer(w, [x.text for x in batch])
                    if len(outputs) != len(batch):
                        raise RuntimeError("cloud returned wrong output count")
                    for item, output in zip(batch, outputs):
                        if not item.done.done():
                            item.done.set_result(output)
                except Exception as exc:
                    for item in batch:
                        if not item.done.done():
                            item.done.set_exception(exc)
                finally:
                    async with self.cv:
                        w.busy = False
                        self.cv.notify_all()
        except asyncio.CancelledError:
            return

    async def infer(self, w, inputs):
        for attempt in range(4):
            try:
                async with self.http.post(f"{CLOUD}/v1/workers/{w.ident}/infer",
                                          json={"inputs": inputs},
                                          timeout=aiohttp.ClientTimeout(total=12)) as r:
                    if r.status in (409, 425):
                        await asyncio.sleep(0.05 * (attempt + 1))
                        continue
                    r.raise_for_status()
                    return (await r.json())["outputs"]
            except (aiohttp.ClientError, asyncio.TimeoutError):
                if attempt == 3:
                    raise
                await asyncio.sleep(0.05 * (attempt + 1))
        raise RuntimeError("inference failed")

    async def predict(self, body):
        loop = asyncio.get_running_loop()
        item = Work(body.get("id"), body["input"], loop.create_future())
        async with self.cv:
            self.last_arrival = loop.time()
            self.queue.append(item)
            need_start = not self.workers
            self.cv.notify_all()
        if need_start:
            asyncio.create_task(self.add_workers(BURST_WORKERS if self.first_burst else STEADY_WORKERS))
            self.first_burst = False
        output = await asyncio.wait_for(item.done, 8.5)
        return web.json_response({"id": item.ident, "output": output})


gateway = Gateway()


async def on_startup(app):
    await gateway.start()


async def on_cleanup(app):
    await gateway.close()


async def healthz(_):
    return web.json_response({"ok": True})


async def predict(req):
    return await gateway.predict(await req.json())


app = web.Application()
app.on_startup.append(on_startup)
app.on_cleanup.append(on_cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
