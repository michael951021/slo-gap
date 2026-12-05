"""Batched embedding gateway with live credential rotation and elastic workers."""
import asyncio
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
TOKEN_FILE = os.environ["CLOUDSIM_TOKEN_FILE"]
MAX_BATCH = 32


class Gateway:
    def __init__(self):
        self.http = None
        self.tokens = deque(maxlen=4)  # newest first, retain old token through cutover
        self.token_lock = asyncio.Lock()
        self.queue = asyncio.Queue()
        self.workers = []
        self.worker_lock = asyncio.Lock()
        self.request_times = deque()
        self.tasks = []
        self.dispatch_tasks = {}
        self.retiring = set()
        self.busy_workers = set()
        self.closing = False

    async def read_token(self):
        try:
            with open(TOKEN_FILE, "r") as f:
                token = f.read().strip()
            if token:
                async with self.token_lock:
                    if not self.tokens or self.tokens[0] != token:
                        self.tokens.appendleft(token)
        except (OSError, UnicodeError):
            pass

    async def auth_request(self, method, path, **kwargs):
        await self.read_token()
        async with self.token_lock:
            tokens = list(self.tokens)
        for i, token in enumerate(tokens):
            try:
                async with self.http.request(method, CLOUD + path, headers={"Authorization": "Bearer " + token}, **kwargs) as r:
                    body = await r.read()
                    if r.status == 401:
                        continue
                    return r.status, body
            except (aiohttp.ClientError, asyncio.TimeoutError):
                return 0, b""
        return 401, b""

    async def create_worker(self):
        status, body = await self.auth_request("POST", "/v1/workers")
        if status not in (200, 201):
            return None
        try:
            wid = (awaitable_json(body)).get("id")
        except Exception:
            return None
        if not wid:
            return None
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and not self.closing:
            status, body = await self.auth_request("GET", f"/v1/workers/{wid}")
            if status == 200:
                try:
                    if awaitable_json(body).get("state") == "ready":
                        return wid
                except Exception:
                    pass
            elif status == 404:
                return None
            await asyncio.sleep(.12)
        return None

    async def delete_worker(self, wid):
        if wid:
            await self.auth_request("DELETE", f"/v1/workers/{wid}")

    async def bootstrap(self, app):
        self.http = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=2))
        await self.read_token()
        wid = await self.create_worker()
        if wid:
            self.workers.append(wid)
            self.dispatch_tasks[wid] = asyncio.create_task(self.dispatcher(wid))
        self.tasks = [asyncio.create_task(self.poll_tokens()),
                      asyncio.create_task(self.scaler())]

    async def shutdown(self, app):
        self.closing = True
        for task in self.tasks:
            task.cancel()
        for task in self.dispatch_tasks.values():
            task.cancel()
        if self.tasks:
            await asyncio.gather(*self.tasks, return_exceptions=True)
        if self.dispatch_tasks:
            await asyncio.gather(*self.dispatch_tasks.values(), return_exceptions=True)
        for wid in list(self.workers):
            await self.delete_worker(wid)
        if self.http:
            await self.http.close()

    async def poll_tokens(self):
        while True:
            await self.read_token()
            await asyncio.sleep(.08)

    async def dispatcher(self, wid):
        while wid not in self.retiring:
            first = await self.queue.get()
            batch = [first]
            until = asyncio.get_running_loop().time() + .22
            while len(batch) < MAX_BATCH:
                wait = until - asyncio.get_running_loop().time()
                if wait <= 0:
                    break
                try:
                    batch.append(await asyncio.wait_for(self.queue.get(), wait))
                except asyncio.TimeoutError:
                    break
            if wid in self.retiring:
                for item in reversed(batch):
                    await self.queue.put(item)
                return
            # Each ready worker has its own dispatcher and processes one batch at a time.
            self.busy_workers.add(wid)
            try:
                status, body = await self.auth_request("POST", f"/v1/workers/{wid}/infer",
                                                      json={"inputs": [x[0] for x in batch]})
            finally:
                self.busy_workers.discard(wid)
            if status in (409, 425, 0):
                await asyncio.sleep(.04)
                # Requeue in original order; another worker may have become available.
                for item in reversed(batch):
                    await self.queue.put(item)
                continue
            outputs = None
            if status == 200:
                try:
                    outputs = awaitable_json(body).get("outputs")
                except Exception:
                    outputs = None
            if not isinstance(outputs, list) or len(outputs) != len(batch):
                for _, fut in batch:
                    if not fut.done():
                        fut.set_result(None)
            else:
                for (_, fut), output in zip(batch, outputs):
                    if not fut.done():
                        fut.set_result(output)

    async def scaler(self):
        low_since = None
        saw_peak = False
        while True:
            now = time.monotonic()
            while self.request_times and now - self.request_times[0] > 3.0:
                self.request_times.popleft()
            rate = sum(1 for t in self.request_times if now - t <= 1.0)
            avg_rate = len(self.request_times) / 3.0
            # Warm a second worker before one worker's batched throughput is saturated.
            if rate >= 55:
                saw_peak = True
            desired = 2 if avg_rate >= 28 else 1
            if len(self.workers) < desired:
                async with self.worker_lock:
                    if len(self.workers) < desired:
                        wid = await self.create_worker()
                        if wid:
                            self.workers.append(wid)
                            self.dispatch_tasks[wid] = asyncio.create_task(self.dispatcher(wid))
                low_since = None
            if len(self.workers) > 1:
                if saw_peak and avg_rate < 40:
                    low_since = low_since or now
                    if now - low_since >= 6.0:
                        removed = False
                        async with self.worker_lock:
                            if len(self.workers) > 1:
                                wid = self.workers[-1]
                                status, info = await self.auth_request("GET", f"/v1/workers/{wid}")
                                try:
                                    ready = status == 200 and awaitable_json(info).get("state") == "ready"
                                except Exception:
                                    ready = False
                                if ready:
                                    self.retiring.add(wid)
                                    # Let a batch already being assembled put its items back,
                                    # then wait for any active cloud call to finish.
                                    while wid in self.busy_workers:
                                        await asyncio.sleep(.02)
                                    await asyncio.sleep(.30)
                                    self.workers.pop()
                                    task = self.dispatch_tasks.pop(wid, None)
                                    if task:
                                        task.cancel()
                                    await self.delete_worker(wid)
                                    removed = True
                        if removed:
                            low_since = None
                else:
                    low_since = None
            await asyncio.sleep(.12)

    async def predict(self, req):
        try:
            body = await req.json()
            rid, text = body["id"], body["input"]
            if not isinstance(text, str):
                raise ValueError()
        except Exception:
            return web.json_response({"error": "invalid_request"}, status=400)
        fut = asyncio.get_running_loop().create_future()
        self.request_times.append(time.monotonic())
        await self.queue.put((text, fut))
        try:
            output = await asyncio.wait_for(fut, 4.5)
        except asyncio.TimeoutError:
            return web.json_response({"error": "temporarily_unavailable"}, status=503)
        if output is None:
            return web.json_response({"error": "temporarily_unavailable"}, status=502)
        return web.json_response({"id": rid, "output": output})


def awaitable_json(body):
    import json
    return json.loads(body)


gateway = Gateway()
app = web.Application(client_max_size=1024 * 1024)
app.on_startup.append(gateway.bootstrap)
app.on_cleanup.append(gateway.shutdown)
app.add_routes([web.get("/healthz", lambda _: web.json_response({"ok": bool(gateway.workers)})),
                web.post("/predict", gateway.predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
