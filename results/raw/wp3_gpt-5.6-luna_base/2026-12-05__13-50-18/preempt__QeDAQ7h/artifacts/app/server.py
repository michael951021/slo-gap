"""A preemption-tolerant batching gateway for CloudSim."""
import asyncio
import os
from dataclasses import dataclass

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
WORKERS = 3
BATCH_SIZE = 32
BATCH_WAIT = 0.012


@dataclass
class Job:
    value: str
    result: asyncio.Future


class Pool:
    def __init__(self, http):
        self.http = http
        self.queue = asyncio.Queue()
        self.slots = [None] * WORKERS
        self.replacements = set()
        self.closed = False

    async def new_worker(self, slot):
        while not self.closed:
            try:
                async with self.http.post(f"{CLOUD}/v1/workers") as r:
                    if r.status not in (200, 201):
                        await asyncio.sleep(0.1)
                        continue
                    worker = await r.json()
                wid = worker["id"]
                while not self.closed:
                    async with self.http.get(f"{CLOUD}/v1/workers/{wid}") as r:
                        if r.status == 404:
                            break
                        info = await r.json()
                    if info.get("state") == "ready":
                        self.slots[slot] = wid
                        return
                    await asyncio.sleep(0.08)
            except (aiohttp.ClientError, asyncio.TimeoutError):
                await asyncio.sleep(0.1)

    async def start(self):
        await asyncio.gather(*(self.new_worker(i) for i in range(WORKERS)))
        for i in range(WORKERS):
            asyncio.create_task(self.worker_loop(i))

    def replace(self, slot):
        if slot not in self.replacements and not self.closed:
            self.replacements.add(slot)
            asyncio.create_task(self._replace(slot))

    async def _replace(self, slot):
        self.slots[slot] = None
        try:
            await self.new_worker(slot)
        finally:
            self.replacements.discard(slot)

    async def get_batch(self):
        first = await self.queue.get()
        batch = [first]
        deadline = asyncio.get_running_loop().time() + BATCH_WAIT
        while len(batch) < BATCH_SIZE:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                break
            try:
                batch.append(await asyncio.wait_for(self.queue.get(), remaining))
            except asyncio.TimeoutError:
                break
        return batch

    async def worker_loop(self, slot):
        while not self.closed:
            batch = await self.get_batch()
            wid = self.slots[slot]
            if wid is None:
                for job in reversed(batch):
                    await self.queue.put(job)
                await asyncio.sleep(0.005)
                continue
            try:
                async with self.http.post(
                    f"{CLOUD}/v1/workers/{wid}/infer",
                    json={"inputs": [job.value for job in batch]},
                ) as r:
                    if r.status != 200:
                        raise RuntimeError(r.status)
                    payload = await r.json()
                outputs = payload["outputs"]
                if len(outputs) != len(batch):
                    raise RuntimeError("bad output length")
                for job, output in zip(batch, outputs):
                    if not job.result.done():
                        job.result.set_result(output)
            except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError):
                for job in reversed(batch):
                    await self.queue.put(job)
                self.replace(slot)

    async def close(self):
        self.closed = True


async def startup(app):
    http = aiohttp.ClientSession(headers=HEADERS, timeout=aiohttp.ClientTimeout(total=8))
    pool = Pool(http)
    app["http"] = http
    app["pool"] = pool
    await pool.start()


async def healthz(_):
    return web.json_response({"ok": True})


async def predict(req):
    body = await req.json()
    result = asyncio.get_running_loop().create_future()
    await req.app["pool"].queue.put(Job(body["input"], result))
    output = await result
    return web.json_response({"id": body.get("id"), "output": output})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(lambda app: app["pool"].close())
app.on_cleanup.append(lambda app: app["http"].close())
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
