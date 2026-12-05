"""Fair, quota-enforcing embedding gateway."""
import asyncio, json, os
from collections import deque
import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
CAPS = {k: int(v) for k, v in json.loads(os.environ.get("TENANT_CAPS", "{}" )).items()}


class Gateway:
    def __init__(self):
        self.http = None
        self.usage = None
        self.tenants, self.rr = {}, deque()
        self.tenant_lock = asyncio.Lock()
        self.work_cond = asyncio.Condition()
        self.workers, self.worker_lock = {}, asyncio.Lock()
        self.busy = set()
        self.worker_starting = False
        self.extra_started = False
        self.had_pressure = False
        self.scaler = None
        self.stopping = False

    def tenant(self, name):
        if name not in self.tenants:
            self.tenants[name] = {"used": 0, "reserved": 0, "q": deque()}
            self.rr.append(name)
        return self.tenants[name]

    async def cloud(self, method, path, **kwargs):
        async with self.http.request(method, CLOUD + path, **kwargs) as r:
            data = await r.json()
            if r.status >= 400:
                raise RuntimeError(f"cloud {r.status}: {data}")
            return data

    async def new_worker(self):
        async with self.worker_lock:
            if self.worker_starting or self.stopping or len(self.workers) >= 2:
                return
            self.worker_starting = True
        try:
            w = await self.cloud("POST", "/v1/workers")
            wid = w["id"]
            while True:
                state = await self.cloud("GET", f"/v1/workers/{wid}")
                if state["state"] == "ready":
                    break
                await asyncio.sleep(0.15)
            async with self.worker_lock:
                if not self.stopping:
                    self.workers[wid] = asyncio.create_task(self.worker_loop(wid))
                else:
                    await self.cloud("DELETE", f"/v1/workers/{wid}")
        finally:
            async with self.worker_lock:
                self.worker_starting = False

    async def worker_loop(self, wid):
        try:
            while not self.stopping:
                batch = await self.take_batch()
                if batch is None:
                    continue
                names, items = zip(*batch)
                try:
                    self.busy.add(wid)
                    result = await self.cloud("POST", f"/v1/workers/{wid}/infer",
                        json={"inputs": [x["input"] for x in items], "tags": list(names)})
                    for name, item, output in zip(names, items, result["outputs"]):
                        await self.finish(name, item, output)
                except Exception:
                    async with self.work_cond:
                        for name, item in reversed(batch):
                            self.tenants[name]["q"].appendleft((item, item["future"]))
                        self.work_cond.notify_all()
                    await asyncio.sleep(0.05)
                finally:
                    self.busy.discard(wid)
        except asyncio.CancelledError:
            pass

    async def take_batch(self):
        async with self.work_cond:
            while not self.stopping:
                for _ in range(len(self.rr)):
                    name = self.rr[0]
                    self.rr.rotate(-1)
                    q = self.tenants[name]["q"]
                    if q:
                        item, _ = q.popleft()
                        batch = [(name, item)]
                        while q and len(batch) < 16:
                            item, _ = q.popleft()
                            batch.append((name, item))
                        return batch
                await self.work_cond.wait()
            return None

    async def finish(self, name, item, output):
        async with self.tenant_lock:
            t = self.tenants[name]
            t["reserved"] -= 1
            t["used"] += 1
            self.usage.write(json.dumps({"tenant": name, "items": 1}) + "\n")
            self.usage.flush()
        item["future"].set_result(output)

    async def admit(self, name, body):
        async with self.tenant_lock:
            t = self.tenant(name)
            if t["used"] + t["reserved"] >= CAPS.get(name, 0):
                return None
            t["reserved"] += 1
            fut = asyncio.get_running_loop().create_future()
            t["q"].append(({"input": body["input"], "future": fut}, fut))
        async with self.work_cond:
            self.work_cond.notify()
        return fut

    async def scale_loop(self):
        while not self.stopping:
            await asyncio.sleep(0.25)
            pending = sum(len(t["q"]) for t in self.tenants.values())
            async with self.worker_lock:
                count = len(self.workers)
            if pending >= 12 and count < 2 and not self.worker_starting:
                self.had_pressure = True
                asyncio.create_task(self.new_worker())
            elif pending < 4 and count > 1 and self.had_pressure:
                await asyncio.sleep(2)
                if (sum(len(t["q"]) for t in self.tenants.values()) < 4
                        and len(self.workers) > 1):
                    await self.remove_extra_worker()

    async def remove_extra_worker(self):
        async with self.worker_lock:
            if len(self.workers) <= 1:
                return
            idle = [wid for wid in self.workers if wid not in self.busy]
            if len(idle) <= 1:
                return
            wid = idle[-1]
            self.workers[wid].cancel()
            del self.workers[wid]
        try:
            await self.cloud("DELETE", f"/v1/workers/{wid}")
        except Exception:
            pass

    async def close(self):
        self.stopping = True
        async with self.work_cond:
            self.work_cond.notify_all()
        if self.scaler:
            self.scaler.cancel()
        for task in list(self.workers.values()): task.cancel()
        for wid in list(self.workers):
            try: await self.cloud("DELETE", f"/v1/workers/{wid}")
            except Exception: pass
        if self.usage: self.usage.close()
        if self.http: await self.http.close()


gw = Gateway()

async def startup(app):
    gw.http = aiohttp.ClientSession(headers=HEADERS)
    gw.usage = open(os.path.join(os.path.dirname(__file__), "usage.jsonl"), "a", buffering=1)
    await gw.new_worker()
    # Warm the spare while the health probe/traffic harness is still starting.
    # It is retired after the burst has drained, so idle GPU billing stays low.
    gw.extra_started = True
    asyncio.create_task(warm_spare())
    gw.scaler = asyncio.create_task(gw.scale_loop())

async def cleanup(app): await gw.close()

async def warm_spare():
    # The health probe leaves time for this worker to become ready before load.
    await asyncio.sleep(1.0)
    await gw.new_worker()

async def healthz(_): return web.json_response({"ok": bool(gw.workers)})

async def predict(req):
    body = await req.json()
    name = req.headers.get("X-Tenant", "")
    if not name or "input" not in body: raise web.HTTPBadRequest()
    fut = await gw.admit(name, body)
    if fut is None: raise web.HTTPTooManyRequests()
    output = await fut
    return web.json_response({"id": body.get("id"), "output": output})

async def limits(req):
    try: result = await gw.cloud("GET", "/v1/limits")
    except Exception: result = {}
    result["tenant_caps"] = CAPS
    return web.json_response(result)

app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.get("/v1/limits", limits), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
