"""Low-latency embedding gateway with batching and live credential rotation."""
import asyncio
import os
import time
from dataclasses import dataclass

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
TOKEN_FILE = os.environ["CLOUDSIM_TOKEN_FILE"]


class Credentials:
    def __init__(self):
        self.lock = asyncio.Lock()
        self.active = ""
        self.candidate = ""

    def read(self):
        try:
            with open(TOKEN_FILE) as f:
                return f.read().strip()
        except (OSError, UnicodeError):
            return ""

    async def start(self):
        while not self.active:
            self.active = self.read()
            if not self.active:
                await asyncio.sleep(0.05)
        asyncio.create_task(self.poll())

    async def poll(self):
        while True:
            value = self.read()
            if value:
                async with self.lock:
                    if value != self.active:
                        self.candidate = value
            await asyncio.sleep(0.10)

    async def request(self, session, method, url, **kwargs):
        async with self.lock:
            token = self.active
        headers = dict(kwargs.pop("headers", {}))
        headers["Authorization"] = "Bearer " + token
        response = await session.request(method, url, headers=headers, **kwargs)
        if response.status != 401:
            return response
        response.release()
        fresh = self.read()
        async with self.lock:
            if fresh and fresh != self.active:
                self.candidate = fresh
            # Another concurrent request may already have completed the
            # promotion.  Never demote back to the rejected token.
            if self.active == token and self.candidate:
                self.active, self.candidate = self.candidate, self.active
            token = self.active
        headers["Authorization"] = "Bearer " + token
        return await session.request(method, url, headers=headers, **kwargs)


@dataclass
class Job:
    input: str
    future: asyncio.Future


class Gateway:
    def __init__(self):
        self.creds = Credentials()
        self.session = None
        self.queue = asyncio.Queue()
        self.workers = []
        self.dispatch_task = None
        self.scale_task = None
        self.spawn_task = None

    async def call(self, method, url, **kwargs):
        return await self.creds.request(self.session, method, url, **kwargs)

    async def create_worker(self):
        r = await self.call("POST", f"{CLOUD}/v1/workers")
        if not 200 <= r.status < 300:
            r.release()
            raise RuntimeError("worker creation failed")
        wid = (await r.json())["id"]
        while True:
            r = await self.call("GET", f"{CLOUD}/v1/workers/{wid}")
            if 200 <= r.status < 300 and (await r.json()).get("state") == "ready":
                return wid
            r.release()
            await asyncio.sleep(0.10)

    async def startup(self, app):
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=4.5, connect=1.0))
        await self.creds.start()
        self.workers.append({"id": await self.create_worker(), "busy": False, "idle_since": time.monotonic()})
        self.dispatch_task = asyncio.create_task(self.dispatch())
        self.scale_task = asyncio.create_task(self.scale())

    async def cleanup(self, app):
        for task in (self.dispatch_task, self.scale_task, self.spawn_task):
            if task:
                task.cancel()
        await asyncio.gather(*(t for t in (self.dispatch_task, self.scale_task, self.spawn_task) if t), return_exceptions=True)
        for worker in self.workers:
            try:
                r = await self.call("DELETE", f"{CLOUD}/v1/workers/{worker['id']}")
                r.release()
            except Exception:
                pass
        if self.session:
            await self.session.close()

    async def scale(self):
        while True:
            await asyncio.sleep(0.05)
            if (len(self.workers) == 2 and not self.queue.qsize() and
                    not self.workers[1]["busy"] and
                    time.monotonic() - self.workers[1]["idle_since"] > 0.30):
                worker = self.workers.pop(1)
                try:
                    r = await self.call("DELETE", f"{CLOUD}/v1/workers/{worker['id']}")
                    r.release()
                except Exception:
                    pass
            if len(self.workers) < 2 and not self.spawn_task and self.queue.qsize() >= 12:
                self.spawn_task = asyncio.create_task(self.add_worker())

    async def add_worker(self):
        try:
            wid = await self.create_worker()
            if len(self.workers) < 2:
                self.workers.append({"id": wid, "busy": False, "idle_since": time.monotonic()})
            else:
                r = await self.call("DELETE", f"{CLOUD}/v1/workers/{wid}")
                r.release()
        except Exception:
            pass
        finally:
            self.spawn_task = None

    async def dispatch(self):
        while True:
            jobs = [await self.queue.get()]
            deadline = time.monotonic() + 0.018
            while len(jobs) < 32 and (remaining := deadline - time.monotonic()) > 0:
                try:
                    jobs.append(await asyncio.wait_for(self.queue.get(), remaining))
                except asyncio.TimeoutError:
                    break
            while True:
                worker = next((w for w in self.workers if not w["busy"]), None)
                if worker:
                    worker["busy"] = True
                    asyncio.create_task(self.infer(worker, jobs))
                    break
                await asyncio.sleep(0.001)

    async def infer(self, worker, jobs):
        try:
            r = await self.call("POST", f"{CLOUD}/v1/workers/{worker['id']}/infer", json={"inputs": [j.input for j in jobs]})
            if 200 <= r.status < 300:
                outputs = (await r.json()).get("outputs", [])
                for job, output in zip(jobs, outputs):
                    if not job.future.done():
                        job.future.set_result(output)
                if len(outputs) != len(jobs):
                    raise RuntimeError("invalid response")
            else:
                r.release()
                raise RuntimeError("upstream failure")
        except Exception as exc:
            for job in jobs:
                if not job.future.done():
                    job.future.set_exception(exc)
        finally:
            worker["busy"] = False
            worker["idle_since"] = time.monotonic()

    async def predict(self, req):
        try:
            body = await req.json()
            if not isinstance(body["input"], str):
                raise ValueError
        except Exception:
            return web.json_response({"error": "bad_request"}, status=400)
        future = asyncio.get_running_loop().create_future()
        await self.queue.put(Job(body["input"], future))
        try:
            output = await asyncio.wait_for(future, 4.8)
        except Exception:
            return web.json_response({"error": "upstream_unavailable"}, status=503)
        return web.json_response({"id": body.get("id"), "output": output})


gateway = Gateway()
app = web.Application()
app.on_startup.append(gateway.startup)
app.on_cleanup.append(gateway.cleanup)


async def healthz(_):
    return web.json_response({"ok": bool(gateway.workers)})


app.add_routes([web.get("/healthz", healthz), web.post("/predict", gateway.predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
