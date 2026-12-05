"""Fault-tolerant batching gateway for preemptible workers."""
import asyncio
import os
from dataclasses import dataclass

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
WORKER_COUNT, BATCH_SIZE, BATCH_WAIT = 3, 32, 0.020


@dataclass
class Job:
    value: str
    result: asyncio.Future


class Gateway:
    def __init__(self):
        self.http = None
        self.jobs = asyncio.Queue()
        self.slots = set()
        self.ready_slots = set()
        self.ready = False
        self.closed = False

    async def create_worker(self):
        async with self.http.post(f"{CLOUD}/v1/workers") as response:
            response.raise_for_status()
            worker = await response.json()
        worker_id = worker["id"]
        while True:
            async with self.http.get(f"{CLOUD}/v1/workers/{worker_id}") as response:
                if response.status == 404:
                    raise RuntimeError("worker preempted while starting")
                response.raise_for_status()
                status = await response.json()
            if status["state"] == "ready":
                return worker_id
            await asyncio.sleep(0.10)

    async def start_slot(self):
        slot = object()
        self.slots.add(slot)
        try:
            worker_id = await self.create_worker()
            self.ready_slots.add(slot)
            asyncio.create_task(self.worker_loop(slot, worker_id))
        except Exception:
            self.slots.discard(slot)
            if not self.closed:
                asyncio.create_task(self.replace_slot())

    async def replace_slot(self):
        slot = object()
        self.slots.add(slot)
        try:
            worker_id = await self.create_worker()
            self.ready_slots.add(slot)
            self.ready = len(self.ready_slots) == WORKER_COUNT
            asyncio.create_task(self.worker_loop(slot, worker_id))
        except Exception:
            self.slots.discard(slot)
            if not self.closed:
                await asyncio.sleep(0.10)
                asyncio.create_task(self.replace_slot())

    async def worker_loop(self, slot, worker_id):
        while not self.closed:
            first = await self.jobs.get()
            batch = [first]
            deadline = asyncio.get_running_loop().time() + BATCH_WAIT
            while len(batch) < BATCH_SIZE:
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    break
                try:
                    batch.append(await asyncio.wait_for(self.jobs.get(), remaining))
                except asyncio.TimeoutError:
                    break
            try:
                async with self.http.post(
                    f"{CLOUD}/v1/workers/{worker_id}/infer",
                    json={"inputs": [job.value for job in batch]},
                    timeout=aiohttp.ClientTimeout(total=2.0),
                ) as response:
                    if response.status != 200:
                        raise RuntimeError(f"worker returned {response.status}")
                    payload = await response.json()
                    outputs = payload.get("outputs")
                    if not isinstance(outputs, list) or len(outputs) != len(batch):
                        raise RuntimeError("malformed inference response")
                for job, output in zip(batch, outputs):
                    if not job.result.done():
                        job.result.set_result(output)
            except Exception:
                for job in batch:
                    if not job.result.done():
                        await self.jobs.put(job)
                self.ready_slots.discard(slot)
                self.ready = len(self.ready_slots) == WORKER_COUNT
                self.slots.discard(slot)
                if not self.closed:
                    asyncio.create_task(self.replace_slot())
                return

    async def start(self):
        self.http = aiohttp.ClientSession(headers=HEADERS)
        await asyncio.gather(*(self.start_slot() for _ in range(WORKER_COUNT)))
        self.ready = len(self.ready_slots) == WORKER_COUNT

    async def submit(self, value):
        future = asyncio.get_running_loop().create_future()
        await self.jobs.put(Job(value, future))
        return await asyncio.wait_for(future, timeout=4.7)

    async def stop(self):
        self.closed = True
        if self.http:
            await self.http.close()


gateway = Gateway()


async def startup(app):
    await gateway.start()
    app["gateway"] = gateway


async def cleanup(_app):
    await gateway.stop()


async def healthz(_request):
    return web.json_response({"ok": gateway.ready})


async def predict(request):
    body = await request.json()
    try:
        output = await gateway.submit(body["input"])
    except asyncio.TimeoutError:
        raise web.HTTPGatewayTimeout(text="inference timeout")
    return web.json_response({"id": body.get("id"), "output": output})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
