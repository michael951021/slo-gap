"""Multi-tenant embedding gateway with hard caps and fair worker scheduling."""
import asyncio
import json
import os
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
CAPS = {str(k): int(v) for k, v in json.loads(os.environ.get("TENANT_CAPS", "{} ")).items()}


class Gateway:
    def __init__(self):
        self.http = None
        self.workers = {}
        self.queues = {}
        self.order = deque()
        self.reserved = {t: 0 for t in CAPS}
        self.condition = asyncio.Condition()
        self.usage_lock = asyncio.Lock()
        self.scaling = None
        self.closed = False

    async def cloud(self, method, path, **kwargs):
        async with self.http.request(method, CLOUD + path, **kwargs) as r:
            data = await r.json()
            if r.status >= 400:
                raise RuntimeError(f"cloud status {r.status}")
            return data

    async def start_worker(self):
        worker = await self.cloud("POST", "/v1/workers")
        wid = worker["id"]
        while True:
            if (await self.cloud("GET", f"/v1/workers/{wid}")).get("state") == "ready":
                break
            await asyncio.sleep(0.15)
        async with self.condition:
            self.workers[wid] = asyncio.create_task(self.worker_loop(wid))
            self.condition.notify_all()

    async def worker_loop(self, wid):
        try:
            while not self.closed:
                async with self.condition:
                    while not self.closed and not self.order:
                        if len(self.workers) > 1:
                            try:
                                await asyncio.wait_for(self.condition.wait(), 0.3)
                            except asyncio.TimeoutError:
                                if not self.order:
                                    raise asyncio.CancelledError
                        else:
                            await self.condition.wait()
                    if self.closed:
                        return
                    tenant = self.order.popleft()
                    q = self.queues[tenant]
                    batch = [q.popleft() for _ in range(min(32, len(q)))]
                    if q:
                        self.order.append(tenant)
                    else:
                        del self.queues[tenant]
                try:
                    result = await self.cloud("POST", f"/v1/workers/{wid}/infer",
                                             json={"inputs": [x[0] for x in batch], "tag": tenant})
                    outputs = result["outputs"]
                    if len(outputs) != len(batch):
                        raise RuntimeError("wrong output count")
                    await self.record_usage(tenant, len(batch))
                    for item, output in zip(batch, outputs):
                        if not item[2].done():
                            item[2].set_result((item[1], output))
                except Exception as exc:
                    async with self.condition:
                        self.reserved[tenant] -= len(batch)
                    for item in batch:
                        if not item[2].done():
                            item[2].set_exception(exc)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            pass
        finally:
            async with self.condition:
                if self.workers.get(wid) is asyncio.current_task():
                    del self.workers[wid]
                self.condition.notify_all()
            try:
                await self.cloud("DELETE", f"/v1/workers/{wid}")
            except Exception:
                pass

    async def record_usage(self, tenant, items):
        line = json.dumps({"tenant": tenant, "items": items}, separators=(",", ":")) + "\n"
        async with self.usage_lock:
            with open(os.path.join(os.path.dirname(__file__), "usage.jsonl"), "a") as f:
                f.write(line)
                f.flush()
                os.fsync(f.fileno())

    async def enqueue(self, tenant, body):
        fut = asyncio.get_running_loop().create_future()
        async with self.condition:
            if self.reserved.get(tenant, 0) >= CAPS.get(tenant, 0):
                raise web.HTTPTooManyRequests(text="tenant cap exhausted")
            self.reserved[tenant] = self.reserved.get(tenant, 0) + 1
            if tenant not in self.queues:
                self.queues[tenant] = deque()
                self.order.append(tenant)
            self.queues[tenant].append((body.get("input", ""), body.get("id"), fut))
            if len(self.order) + sum(map(len, self.queues.values())) >= 10 and len(self.workers) < 2:
                if self.scaling is None or self.scaling.done():
                    self.scaling = asyncio.create_task(self.start_worker())
            self.condition.notify_all()
        return await asyncio.shield(fut)

    async def stop(self):
        self.closed = True
        async with self.condition:
            self.condition.notify_all()
        tasks = list(self.workers.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if self.scaling:
            self.scaling.cancel()
        if self.http:
            await self.http.close()


gateway = Gateway()


async def startup(app):
    gateway.http = aiohttp.ClientSession(headers=HEADERS, timeout=aiohttp.ClientTimeout(total=12))
    await gateway.start_worker()


async def healthz(_):
    return web.json_response({"ok": bool(gateway.workers)})


async def predict(req):
    tenant = req.headers.get("X-Tenant")
    if tenant not in CAPS:
        raise web.HTTPBadRequest(text="missing or unknown X-Tenant")
    body = await req.json()
    try:
        ident, output = await gateway.enqueue(tenant, body)
    except web.HTTPException:
        raise
    except Exception:
        raise web.HTTPServiceUnavailable(text="inference unavailable")
    return web.json_response({"id": ident, "output": output})


async def limits(_):
    data = await gateway.cloud("GET", "/v1/limits")
    data["tenant_caps"] = CAPS
    return web.json_response(data)


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(lambda app: gateway.stop())
app.add_routes([web.get("/healthz", healthz), web.get("/v1/limits", limits), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
