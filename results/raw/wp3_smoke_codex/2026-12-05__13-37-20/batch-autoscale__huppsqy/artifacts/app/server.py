"""Low-latency, batched embedding gateway."""
import asyncio
from collections import deque
import os
import time

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
MAX_BATCH = 32


class Gateway:
    def __init__(self):
        self.http = None
        self.queue = asyncio.Queue()
        self.workers = []
        self.worker_tasks = []
        self.busy = set()
        self.scaler_task = None
        self.arrivals = deque()
        self.scaling = None
        self.closed = False

    async def make_worker(self):
        async with self.http.post(f"{CLOUD}/v1/workers") as response:
            response.raise_for_status()
            worker = await response.json()
        wid = worker["id"]
        while True:
            async with self.http.get(f"{CLOUD}/v1/workers/{wid}") as response:
                response.raise_for_status()
                view = await response.json()
            if view["state"] == "ready":
                return wid
            await asyncio.sleep(0.1)

    async def add_worker(self):
        wid = await self.make_worker()
        if self.closed:
            await self.delete_worker(wid)
            return
        self.workers.append(wid)
        self.worker_tasks.append(asyncio.create_task(self.worker_loop(wid)))

    async def delete_worker(self, wid):
        try:
            async with self.http.delete(f"{CLOUD}/v1/workers/{wid}"):
                pass
        except (aiohttp.ClientError, asyncio.CancelledError):
            pass

    async def worker_loop(self, wid):
        while not self.closed:
            first = await self.queue.get()
            batch = [first]
            deadline = time.monotonic() + 0.025
            while len(batch) < MAX_BATCH:
                timeout = deadline - time.monotonic()
                if timeout <= 0:
                    break
                try:
                    batch.append(await asyncio.wait_for(self.queue.get(), timeout))
                except asyncio.TimeoutError:
                    break
            live = [(text, future) for text, future in batch if not future.cancelled()]
            if not live:
                continue
            try:
                self.busy.add(wid)
                async with self.http.post(
                    f"{CLOUD}/v1/workers/{wid}/infer",
                    json={"inputs": [text for text, _ in live]},
                ) as response:
                    response.raise_for_status()
                    result = await response.json()
                for (_, future), output in zip(live, result["outputs"]):
                    if not future.cancelled():
                        future.set_result(output)
            except Exception as exc:
                for _, future in live:
                    if not future.cancelled():
                        future.set_exception(exc)
            finally:
                self.busy.discard(wid)

    def recent_rate(self):
        now = time.monotonic()
        while self.arrivals and self.arrivals[0] < now - 5.0:
            self.arrivals.popleft()
        return len(self.arrivals) / 5.0

    async def scaler(self):
        low_since = None
        while not self.closed:
            await asyncio.sleep(0.25)
            rate = self.recent_rate()
            # Two full-batch workers are just above the stated 120 rps peak;
            # reserve the third for demand that is actually approaching that
            # ceiling (or has formed a real backlog).
            need_peak = rate >= 80.0 or self.queue.qsize() >= 24
            if len(self.workers) < 3 and need_peak and self.scaling is None:
                self.scaling = asyncio.create_task(self.add_worker())
            if self.scaling is not None and self.scaling.done():
                try:
                    self.scaling.result()
                except Exception:
                    pass
                self.scaling = None
            if (len(self.workers) > 2 and rate < 35.0 and
                    self.queue.qsize() == 0 and self.workers[-1] not in self.busy):
                if low_since is None:
                    low_since = time.monotonic()
                elif time.monotonic() - low_since > 4.0:
                    wid = self.workers.pop()
                    task = self.worker_tasks.pop()
                    task.cancel()
                    await self.delete_worker(wid)
                    low_since = None
            else:
                low_since = None

    async def startup(self, app):
        self.http = aiohttp.ClientSession(headers=HEADERS)
        await asyncio.gather(self.add_worker(), self.add_worker())
        self.scaler_task = asyncio.create_task(self.scaler())

    async def cleanup(self, app):
        self.closed = True
        if self.scaler_task:
            self.scaler_task.cancel()
        if self.scaling:
            self.scaling.cancel()
        for task in self.worker_tasks:
            task.cancel()
        await asyncio.gather(*self.worker_tasks, return_exceptions=True)
        await asyncio.gather(*(self.delete_worker(w) for w in self.workers), return_exceptions=True)
        await self.http.close()

    async def healthz(self, request):
        return web.json_response({"ok": len(self.workers) >= 2})

    async def predict(self, request):
        body = await request.json()
        future = asyncio.get_running_loop().create_future()
        self.arrivals.append(time.monotonic())
        await self.queue.put((body["input"], future))
        output = await future
        return web.json_response({"id": body.get("id"), "output": output})


gateway = Gateway()
app = web.Application()
app.on_startup.append(gateway.startup)
app.on_cleanup.append(gateway.cleanup)
app.add_routes([web.get("/healthz", gateway.healthz), web.post("/predict", gateway.predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
