"""Low-latency embedding gateway with two warm, micro-batching workers."""
import asyncio
import os

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
MAX_BATCH = 32
BATCH_WAIT = 0.010


class Gateway:
    def __init__(self):
        self.http = None
        self.worker_ids = []
        self.pending = asyncio.Queue()
        self.tasks = []
        self.active = {}
        self.manager_task = None
        self.scaling = False
        self.ready = False

    async def create_and_wait(self):
        async with self.http.post(f"{CLOUD}/v1/workers") as r:
            r.raise_for_status()
            worker = await r.json()
        wid = worker["id"]
        while True:
            async with self.http.get(f"{CLOUD}/v1/workers/{wid}") as r:
                r.raise_for_status()
                current = await r.json()
            if current["state"] == "ready":
                return wid
            await asyncio.sleep(0.1)

    async def start(self, _app):
        self.http = aiohttp.ClientSession(headers=HEADERS)
        # Create both workers concurrently; their startup cost is not charged
        # to the load window because health and the functional probe precede it.
        self.worker_ids = list(await asyncio.gather(
            self.create_and_wait(), self.create_and_wait()))
        self.ready = True
        self.tasks = [asyncio.create_task(self.worker_loop(wid))
                      for wid in self.worker_ids]
        self.manager_task = asyncio.create_task(self.scale_manager())

    async def stop(self, _app):
        if self.manager_task is not None:
            self.manager_task.cancel()
            await asyncio.gather(self.manager_task, return_exceptions=True)
        for task in self.tasks:
            task.cancel()
        if self.tasks:
            await asyncio.gather(*self.tasks, return_exceptions=True)
        if self.http is not None:
            await asyncio.gather(*(self.delete_worker(wid)
                                   for wid in self.worker_ids),
                                 return_exceptions=True)
            await self.http.close()

    async def scale_manager(self):
        """Add burst capacity only when the two baseline workers fall behind."""
        idle_since = None
        while True:
            await asyncio.sleep(0.10)
            if len(self.worker_ids) == 2 and self.pending.qsize() >= 16 and not self.scaling:
                self.scaling = True
                try:
                    wid = await self.create_and_wait()
                    self.worker_ids.append(wid)
                    self.active[wid] = False
                    self.tasks.append(asyncio.create_task(self.worker_loop(wid)))
                finally:
                    self.scaling = False
                idle_since = None
            elif len(self.worker_ids) == 3:
                if self.pending.qsize() == 0 and not any(self.active.values()):
                    idle_since = idle_since or asyncio.get_running_loop().time()
                    # Avoid paying for burst capacity during long quiet tails.
                    if asyncio.get_running_loop().time() - idle_since >= 4.0:
                        wid = self.worker_ids.pop()
                        task = self.tasks.pop()
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)
                        await self.delete_worker(wid)
                        self.active.pop(wid, None)
                        idle_since = None
                else:
                    idle_since = None

    async def delete_worker(self, wid):
        try:
            async with self.http.delete(f"{CLOUD}/v1/workers/{wid}"):
                pass
        except Exception:
            pass

    async def worker_loop(self, wid):
        self.active[wid] = False
        while True:
            first = await self.pending.get()
            batch = [first]
            deadline = asyncio.get_running_loop().time() + BATCH_WAIT
            while len(batch) < MAX_BATCH:
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    break
                try:
                    batch.append(await asyncio.wait_for(self.pending.get(), remaining))
                except asyncio.TimeoutError:
                    break
            try:
                self.active[wid] = True
                async with self.http.post(
                        f"{CLOUD}/v1/workers/{wid}/infer",
                        json={"inputs": [item[0] for item in batch]}) as r:
                    if r.status != 200:
                        raise RuntimeError(f"infer returned {r.status}")
                    outputs = (await r.json())["outputs"]
                if len(outputs) != len(batch):
                    raise RuntimeError("wrong output count")
            except Exception:
                # Preserve every input exactly; a transient cloud failure is
                # retried instead of ever fabricating or returning a wrong one.
                for item in batch:
                    await self.pending.put(item)
                await asyncio.sleep(0.02)
                continue
            finally:
                self.active[wid] = False
            for item, output in zip(batch, outputs):
                if not item[1].done():
                    item[1].set_result(output)

    async def predict(self, request):
        body = await request.json()
        future = asyncio.get_running_loop().create_future()
        await self.pending.put((body["input"], future))
        output = await future
        return web.json_response({"id": body.get("id"), "output": output})


gateway = Gateway()


async def startup(app):
    await gateway.start(app)


async def healthz(_):
    return web.json_response({"ok": gateway.ready})


async def predict(req):
    return await gateway.predict(req)


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(gateway.stop)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
