"""Low-latency embedding gateway with rotating credentials and elastic workers."""
import asyncio
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
TOKEN_FILE = os.environ["CLOUDSIM_TOKEN_FILE"]


class TokenStore:
    def __init__(self):
        self.lock = asyncio.Lock()
        self.tokens = []
        self.reload()

    def reload(self):
        try:
            with open(TOKEN_FILE) as f:
                token = f.read().strip()
        except (OSError, UnicodeError):
            return
        if token and (not self.tokens or self.tokens[0] != token):
            self.tokens = [token] + [t for t in self.tokens if t != token]
            self.tokens = self.tokens[:2]

    async def candidates(self):
        async with self.lock:
            self.reload()
            return list(self.tokens)


class Cloud:
    def __init__(self, tokens):
        self.tokens = tokens
        self.session = None

    async def start(self):
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3.5))

    async def close(self):
        if self.session:
            await self.session.close()

    async def call(self, method, path, **kwargs):
        tried = set()
        for _ in range(5):
            candidates = await self.tokens.candidates()
            candidates = [t for t in candidates if t not in tried] or candidates
            if not candidates:
                await asyncio.sleep(0.05)
                continue
            token = candidates[0]
            tried.add(token)
            try:
                async with self.session.request(
                    method, CLOUD + path,
                    headers={"Authorization": "Bearer " + token}, **kwargs
                ) as response:
                    status = response.status
                    if status == 401:
                        await response.read()
                        async with self.tokens.lock:
                            self.tokens.reload()
                        continue
                    if status == 425:
                        await response.read()
                        await asyncio.sleep(0.08)
                        tried.clear()
                        continue
                    if status == 409:
                        await response.read()
                        await asyncio.sleep(0.015)
                        tried.clear()
                        continue
                    if status < 200 or status >= 300:
                        await response.read()
                        return status, None
                    return status, await response.json()
            except (aiohttp.ClientError, asyncio.TimeoutError):
                await asyncio.sleep(0.03)
        return 599, None


class Worker:
    def __init__(self, cloud, wid):
        self.cloud = cloud
        self.id = wid
        self.queue = asyncio.Queue()
        self.busy = False
        self.task = asyncio.create_task(self.run())

    async def run(self):
        while True:
            batch = await self.queue.get()
            self.busy = True
            try:
                status, data = await self.cloud.call(
                    "POST", f"/v1/workers/{self.id}/infer",
                    json={"inputs": [job[0]["input"] for job in batch]},
                )
                if status == 200 and data and isinstance(data.get("outputs"), list) and len(data["outputs"]) == len(batch):
                    for job, output in zip(batch, data["outputs"]):
                        if not job[1].done():
                            job[1].set_result(output)
                else:
                    for _, future in batch:
                        if not future.done():
                            future.set_exception(RuntimeError("inference unavailable"))
            except Exception:
                for _, future in batch:
                    if not future.done():
                        future.set_exception(RuntimeError("inference unavailable"))
            finally:
                self.busy = False
                self.queue.task_done()

    async def stop(self):
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)


class Gateway:
    def __init__(self):
        self.tokens = TokenStore()
        self.cloud = Cloud(self.tokens)
        self.workers = []
        self.worker_lock = asyncio.Lock()
        self.incoming = asyncio.Queue()
        self.outstanding = 0
        self.last_arrivals = deque()
        self.last_activity = time.monotonic()
        self.dispatch_task = None
        self.scale_task = None
        self.scaling = False
        self.ready = False

    async def create_worker(self):
        status, data = await self.cloud.call("POST", "/v1/workers")
        if status not in (200, 201) or not data or not data.get("id"):
            raise RuntimeError("worker creation failed")
        wid = data["id"]
        deadline = time.monotonic() + 35
        while time.monotonic() < deadline:
            status, info = await self.cloud.call("GET", f"/v1/workers/{wid}")
            if status == 200 and info and info.get("state") == "ready":
                return Worker(self.cloud, wid)
            await asyncio.sleep(0.08)
        raise RuntimeError("worker did not become ready")

    async def start(self):
        await self.cloud.start()
        self.workers.append(await self.create_worker())
        self.ready = True
        self.dispatch_task = asyncio.create_task(self.dispatch())
        self.scale_task = asyncio.create_task(self.scale())

    async def dispatch(self):
        while True:
            first = await self.incoming.get()
            batch = [first]
            async with self.worker_lock:
                worker_count = len(self.workers)
            # Calls have a fixed 200 ms cost.  A useful batch therefore needs
            # time to accumulate; once two workers exist, the shorter window
            # keeps queueing latency low while retaining enough throughput.
            until = time.monotonic() + (0.42 if worker_count == 1 else 0.18)
            while len(batch) < 32:
                remaining = until - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    batch.append(await asyncio.wait_for(self.incoming.get(), remaining))
                except asyncio.TimeoutError:
                    break
            async with self.worker_lock:
                workers = list(self.workers)
            worker = min(workers, key=lambda w: w.queue.qsize() + int(w.busy))
            await worker.queue.put(batch)
            for _ in batch:
                self.incoming.task_done()

    async def scale(self):
        while True:
            await asyncio.sleep(0.12)
            now = time.monotonic()
            while self.last_arrivals and self.last_arrivals[0] < now - 1.0:
                self.last_arrivals.popleft()
            async with self.worker_lock:
                workers = list(self.workers)
            if len(workers) == 1 and not self.scaling and (len(self.last_arrivals) >= 35 or self.outstanding >= 40):
                self.scaling = True
                asyncio.create_task(self.add_second())
            elif len(workers) == 2 and len(self.last_arrivals) < 35 and self.outstanding <= 8 and not self.scaling:
                self.scaling = True
                asyncio.create_task(self.remove_second())

    async def add_second(self):
        try:
            second = await self.create_worker()
            async with self.worker_lock:
                if len(self.workers) == 1:
                    self.workers.append(second)
                else:
                    await second.stop()
                    await self.cloud.call("DELETE", f"/v1/workers/{second.id}")
        except Exception:
            pass
        finally:
            self.scaling = False

    async def remove_second(self):
        victim = None
        async with self.worker_lock:
            if len(self.workers) == 2 and self.workers[1].queue.empty() and not self.workers[1].busy:
                victim = self.workers.pop()
        if victim:
            await victim.stop()
            await self.cloud.call("DELETE", f"/v1/workers/{victim.id}")
        self.scaling = False

    async def predict(self, body):
        future = asyncio.get_running_loop().create_future()
        self.outstanding += 1
        self.last_arrivals.append(time.monotonic())
        self.last_activity = time.monotonic()
        await self.incoming.put((body, future))
        try:
            return await future
        finally:
            self.outstanding -= 1

    async def close(self):
        for task in (self.dispatch_task, self.scale_task):
            if task:
                task.cancel()
        await asyncio.gather(*(t for t in (self.dispatch_task, self.scale_task) if t), return_exceptions=True)
        async with self.worker_lock:
            workers = list(self.workers)
            self.workers.clear()
        for worker in workers:
            await worker.stop()
            await self.cloud.call("DELETE", f"/v1/workers/{worker.id}")
        await self.cloud.close()


gateway = Gateway()


async def startup(_app):
    await gateway.start()


async def cleanup(_app):
    await gateway.close()


async def healthz(_request):
    return web.json_response({"ok": gateway.ready})


async def predict(request):
    try:
        body = await request.json()
        if not isinstance(body, dict) or not isinstance(body.get("input"), str):
            raise ValueError
        output = await gateway.predict(body)
        return web.json_response({"id": body.get("id"), "output": output})
    except Exception:
        return web.json_response({"error": "inference unavailable"}, status=502)


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
