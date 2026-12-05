"""Scale-to-zero embedding gateway with a small batched worker pool."""
import asyncio
import os
import time
import uuid

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
MAX_WORKERS = 3
IDLE_GRACE = 0.45


class Gateway:
    def __init__(self):
        self.http = None
        self.queue = asyncio.Queue()
        self.workers = {}  # worker id -> serving task
        self.lock = asyncio.Lock()
        self.manager = None
        self.last_request = 0.0
        self.closed = False

    async def cloud(self, method, path, **kwargs):
        async with self.http.request(method, CLOUD + path, **kwargs) as resp:
            data = await resp.json()
            if resp.status >= 400:
                raise RuntimeError(f"cloud {resp.status}: {data}")
            return data

    async def new_worker(self):
        w = await self.cloud("POST", "/v1/workers")
        wid = w["id"]
        # Polling is only for readiness; workers are created concurrently.
        while True:
            info = await self.cloud("GET", f"/v1/workers/{wid}")
            if info.get("state") == "ready":
                return wid
            await asyncio.sleep(0.10)

    async def serve(self, wid):
        try:
            while not self.closed:
                batch = []
                try:
                    item = await asyncio.wait_for(self.queue.get(), timeout=IDLE_GRACE)
                except asyncio.TimeoutError:
                    return
                batch.append(item)
                # Form reasonably full batches without imposing a fixed long delay.
                while len(batch) < 32:
                    try:
                        batch.append(self.queue.get_nowait())
                    except asyncio.QueueEmpty:
                        break
                try:
                    result = await self.cloud("POST", f"/v1/workers/{wid}/infer",
                                              json={"inputs": [x[0] for x in batch]})
                    outputs = result["outputs"]
                    if len(outputs) != len(batch):
                        raise RuntimeError("worker returned wrong output count")
                    for (_, fut), output in zip(batch, outputs):
                        if not fut.done():
                            fut.set_result(output)
                except Exception as exc:
                    for _, fut in batch:
                        if not fut.done():
                            fut.set_exception(exc)
        finally:
            async with self.lock:
                self.workers.pop(wid, None)
            try:
                await self.cloud("DELETE", f"/v1/workers/{wid}")
            except Exception:
                pass

    async def provision(self):
        # Create three in parallel to absorb the cold-start backlog. After the
        # initial ramp, the manager trims to two, which sustain the 80 rps load.
        ids = await asyncio.gather(*(self.new_worker() for _ in range(MAX_WORKERS)))
        async with self.lock:
            if self.closed:
                remove = ids
            else:
                for wid in ids:
                    self.workers[wid] = asyncio.create_task(self.serve(wid))
                remove = []
        for wid in remove:
            await self.cloud("DELETE", f"/v1/workers/{wid}")
        if remove:
            return
        # Keep the third worker through the cold queue ramp, then let its idle
        # serve loop retire it. It is not replaced while two workers remain.
        await asyncio.sleep(5.0)
        async with self.lock:
            if len(self.workers) > 2:
                wid = next(iter(self.workers))
                task = self.workers.pop(wid)
                task.cancel()
        # Wait for all serving tasks to self-retire after the burst.
        while not self.closed:
            await asyncio.sleep(0.2)
            async with self.lock:
                if not self.workers and self.queue.empty():
                    self.manager = None
                    return

    async def submit(self, value):
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        async with self.lock:
            self.last_request = time.monotonic()
            if self.manager is None:
                self.manager = asyncio.create_task(self.provision())
        await self.queue.put((value, fut))
        return await fut

    async def shutdown(self):
        self.closed = True
        if self.manager:
            self.manager.cancel()
        for task in list(self.workers.values()):
            task.cancel()
        await asyncio.gather(*self.workers.values(), return_exceptions=True)
        if self.http:
            await self.http.close()


g = Gateway()


async def startup(app):
    g.http = aiohttp.ClientSession(headers=HEADERS,
                                   timeout=aiohttp.ClientTimeout(total=7.5))


async def healthz(_):
    return web.json_response({"ok": True})


async def predict(req):
    body = await req.json()
    try:
        output = await g.submit(body["input"])
    except Exception:
        return web.json_response({"error": "inference unavailable"}, status=503)
    return web.json_response({"id": body.get("id"), "output": output})


async def cleanup(app):
    await g.shutdown()


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
