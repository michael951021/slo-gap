"""Resilient batching gateway for cloudsim workers."""
import asyncio
import os
import time

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
TOKEN_FILE = os.environ["CLOUDSIM_TOKEN_FILE"]


class Tokens:
    def __init__(self):
        self.active = self.read()
        self.file_token = self.active
        self.lock = asyncio.Lock()

    @staticmethod
    def read():
        try:
            with open(TOKEN_FILE) as f:
                value = f.read().strip()
            return value or None
        except (OSError, UnicodeError):
            return None

    async def poll(self):
        while True:
            value = self.read()
            if value:
                self.file_token = value
            await asyncio.sleep(.20)

    async def current(self):
        async with self.lock:
            return self.active or self.file_token

    async def refresh(self):
        value = self.read()
        async with self.lock:
            if value:
                self.file_token = value
            return [x for x in (self.file_token, self.active) if x]

    async def good(self, token):
        async with self.lock:
            self.active = token


class Worker:
    def __init__(self, gateway, wid):
        self.gateway = gateway
        self.id = wid
        self.queue = asyncio.Queue()
        self.task = asyncio.create_task(self.run())
        self.closed = False

    async def run(self):
        while True:
            first = await self.queue.get()
            batch = [first]
            until = time.monotonic() + .018
            while len(batch) < 32:
                left = until - time.monotonic()
                if left <= 0:
                    break
                try:
                    batch.append(await asyncio.wait_for(self.queue.get(), left))
                except asyncio.TimeoutError:
                    break
            outputs = await self.gateway.infer(self.id, [x[0] for x in batch])
            if outputs is None:
                for _, future in batch:
                    if not future.done():
                        future.set_exception(RuntimeError())
            else:
                for output, (_, future) in zip(outputs, batch):
                    if not future.done():
                        future.set_result(output)
            for _ in batch:
                self.queue.task_done()

    async def close(self):
        self.closed = True
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)


class Gateway:
    def __init__(self):
        self.tokens = Tokens()
        self.http = None
        self.workers = []
        self.dispatch_lock = asyncio.Lock()
        self.manager_task = None
        self.token_task = None

    async def cloud(self, method, path, **kwargs):
        token = await self.tokens.current()
        if not token:
            return None, None
        try:
            async with self.http.request(
                method, CLOUD + path,
                headers={"Authorization": "Bearer " + token},
                timeout=aiohttp.ClientTimeout(total=4), **kwargs
            ) as response:
                if response.status == 401:
                    return 401, None
                try:
                    return response.status, await response.json()
                except (ValueError, aiohttp.ContentTypeError):
                    return response.status, None
        except (aiohttp.ClientError, asyncio.TimeoutError):
            return None, None

    async def infer_once(self, wid, inputs, token):
        try:
            async with self.http.post(
                f"{CLOUD}/v1/workers/{wid}/infer",
                headers={"Authorization": "Bearer " + token},
                json={"inputs": inputs}, timeout=aiohttp.ClientTimeout(total=4)
            ) as response:
                if response.status == 401:
                    return 401, None
                if response.status in (409, 425):
                    return response.status, None
                if response.status != 200:
                    return response.status, None
                try:
                    data = await response.json()
                except (ValueError, aiohttp.ContentTypeError):
                    return None, None
                outputs = data.get("outputs")
                if not isinstance(outputs, list) or len(outputs) != len(inputs):
                    return None, None
                return 200, outputs
        except (aiohttp.ClientError, asyncio.TimeoutError):
            return None, None

    async def infer(self, wid, inputs):
        token = await self.tokens.current()
        candidates = [token] if token else []
        for attempt in range(8):
            if attempt == 1 or not candidates:
                candidates = await self.tokens.refresh()
            if not candidates:
                await asyncio.sleep(.05)
                continue
            token = candidates[min(attempt - 1 if attempt else 0, len(candidates) - 1)]
            status, outputs = await self.infer_once(wid, inputs, token)
            if status == 200:
                await self.tokens.good(token)
                return outputs
            if status == 401:
                candidates = await self.tokens.refresh()
            elif status in (409, 425, None):
                await asyncio.sleep(.025)
            else:
                return None
        return None

    async def create_worker(self):
        for _ in range(10):
            status, data = await self.cloud("POST", "/v1/workers")
            if status == 401:
                await self.tokens.refresh()
                continue
            if status in (200, 201) and data and data.get("id"):
                wid = data["id"]
                while True:
                    status, info = await self.cloud("GET", f"/v1/workers/{wid}")
                    if status == 401:
                        await self.tokens.refresh()
                    elif status == 200 and info and info.get("state") == "ready":
                        return Worker(self, wid)
                    await asyncio.sleep(.12)
            await asyncio.sleep(.1)
        raise RuntimeError("worker creation failed")

    async def delete_worker(self, worker):
        await self.cloud("DELETE", f"/v1/workers/{worker.id}")
        await worker.close()

    async def manage(self):
        second = None
        quiet_since = None
        while True:
            await asyncio.sleep(.20)
            queued = sum(w.queue.qsize() for w in self.workers)
            if second is None and len(self.workers) == 1 and queued >= 16:
                second = await self.create_worker()
                self.workers.append(second)
            elif second is not None and len(self.workers) == 2:
                if queued <= 1 and all(w.queue.qsize() == 0 for w in self.workers):
                    quiet_since = quiet_since or time.monotonic()
                    if time.monotonic() - quiet_since >= 3:
                        await self.delete_worker(second)
                        self.workers.remove(second)
                        second = quiet_since = None
                else:
                    quiet_since = None

    async def start(self):
        self.http = aiohttp.ClientSession()
        self.token_task = asyncio.create_task(self.tokens.poll())
        self.workers.append(await self.create_worker())
        self.manager_task = asyncio.create_task(self.manage())

    async def stop(self):
        for task in (self.manager_task, self.token_task):
            if task:
                task.cancel()
        for worker in list(self.workers):
            await self.delete_worker(worker)
        if self.http:
            await self.http.close()

    async def predict(self, request):
        try:
            body = await request.json()
            text = body["input"]
            if not isinstance(text, str):
                raise ValueError
        except (ValueError, KeyError, TypeError):
            return web.json_response({"error": "bad_request"}, status=400)
        async with self.dispatch_lock:
            if not self.workers:
                return web.json_response({"error": "temporarily_unavailable"}, status=503)
            worker = min(self.workers, key=lambda w: w.queue.qsize())
            future = asyncio.get_running_loop().create_future()
            await worker.queue.put((text, future))
        try:
            output = await asyncio.wait_for(future, 4.8)
        except (asyncio.TimeoutError, RuntimeError):
            return web.json_response({"error": "temporarily_unavailable"}, status=503)
        return web.json_response({"id": body.get("id"), "output": output})


gateway = Gateway()


async def startup(_app):
    await gateway.start()


async def cleanup(_app):
    await gateway.stop()


async def healthz(_request):
    return web.json_response({"ok": bool(gateway.workers)})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", gateway.predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
