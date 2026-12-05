"""Scale-to-zero, batching gateway for the embedding workers."""
import asyncio
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
MAX_WORKERS = 16
BATCH_SIZE = 32
BATCH_WAIT = 0.045
IDLE_TTL = 0.45


class Gateway:
    def __init__(self):
        self.http = None
        self.pending = deque()
        self.workers = {}
        self.creating = 0
        self.changed = asyncio.Event()
        self.arrivals = deque()
        self.burst_started = 0.0
        self.high_demand_until = 0.0
        self.closed = False

    async def start(self, app):
        self.http = aiohttp.ClientSession(headers=HEADERS, timeout=aiohttp.ClientTimeout(total=12))
        app["manager"] = asyncio.create_task(self.manage())

    async def stop(self, app):
        self.closed = True
        self.changed.set()
        app["manager"].cancel()
        await asyncio.gather(app["manager"], return_exceptions=True)
        await asyncio.gather(*(self.remove_worker(wid) for wid in list(self.workers)), return_exceptions=True)
        await self.http.close()

    async def request(self, method, path, **kwargs):
        async with self.http.request(method, CLOUD + path, **kwargs) as response:
            data = await response.json()
            if response.status >= 400:
                raise RuntimeError(f"cloud returned {response.status}: {data}")
            return data

    async def create_worker(self):
        wid = None
        try:
            data = await self.request("POST", "/v1/workers")
            wid = data["id"]
            entry = {"id": wid, "ready": False, "busy": False, "created": time.monotonic(),
                     "last_used": time.monotonic(), "delete": False}
            self.workers[wid] = entry
            while not self.closed:
                status = await self.request("GET", f"/v1/workers/{wid}")
                if status.get("state") == "ready":
                    entry["ready"] = True
                    self.changed.set()
                    return
                await asyncio.sleep(0.12)
        except asyncio.CancelledError:
            raise
        except Exception:
            # A failed startup must not prevent later requests from being served.
            if 'wid' in locals():
                self.workers.pop(wid, None)
            self.changed.set()
        finally:
            self.creating -= 1
            self.changed.set()

    async def remove_worker(self, wid):
        entry = self.workers.pop(wid, None)
        if entry is None:
            return
        try:
            await self.request("DELETE", f"/v1/workers/{wid}")
        except Exception:
            pass
        self.changed.set()

    def record_arrival(self, now):
        self.arrivals.append(now)
        while self.arrivals and now - self.arrivals[0] > 1.0:
            self.arrivals.popleft()

    async def manage(self):
        while not self.closed:
            now = time.monotonic()
            while self.arrivals and now - self.arrivals[0] > 1.0:
                self.arrivals.popleft()
            live = list(self.workers.values())
            demand = len(self.pending)
            busy = sum(w["busy"] for w in live)
            ready = sum(w["ready"] for w in live)
            rate = len(self.arrivals)

            # A short burst launches four in parallel. Once they have drained
            # the cold backlog, retain two workers, enough for 80 r/s in batches.
            if rate >= 20 and self.burst_started == 0:
                self.burst_started = now
                # Includes the cloud's three second startup plus a brief drain window.
                self.high_demand_until = now + 3.6
            if rate < 4 and not self.pending and not busy:
                if self.burst_started and now - max(self.arrivals[-1] if self.arrivals else 0,
                                                      self.high_demand_until) > IDLE_TTL:
                    self.burst_started = 0

            if self.burst_started:
                desired = 4 if now < self.high_demand_until or demand > 48 else 2
                # An isolated functional probe only needs one short lived worker.
                if rate < 8 and demand < 8 and now - self.burst_started < 0.35:
                    desired = 1
            else:
                desired = 1 if demand else 0

            # Delete excess workers before they accumulate idle billing.
            excess = max(0, len(live) - desired)
            if excess:
                candidates = sorted((w for w in live if not w["busy"]),
                                    key=lambda w: (w["ready"], w["created"]))
                for w in candidates[:excess]:
                    await self.remove_worker(w["id"])
            live = list(self.workers.values())
            to_create = max(0, min(desired, MAX_WORKERS) - len(live) - self.creating)
            for _ in range(to_create):
                self.creating += 1
                asyncio.create_task(self.create_worker())

            # Dispatch batches independently; each worker has at most one call.
            ready_workers = [w for w in self.workers.values() if w["ready"] and not w["busy"]]
            for w in ready_workers:
                if not self.pending:
                    break
                if len(self.pending) < BATCH_SIZE and time.monotonic() - self.pending[0][2] < BATCH_WAIT:
                    continue
                batch = [self.pending.popleft() for _ in range(min(BATCH_SIZE, len(self.pending)))]
                w["busy"] = True
                asyncio.create_task(self.infer(w, batch))

            self.changed.clear()
            try:
                await asyncio.wait_for(self.changed.wait(), timeout=0.025)
            except asyncio.TimeoutError:
                pass

    async def infer(self, worker, batch):
        try:
            data = await self.request("POST", f"/v1/workers/{worker['id']}/infer",
                                      json={"inputs": [item[0] for item in batch]})
            outputs = data["outputs"]
            if len(outputs) != len(batch):
                raise RuntimeError("wrong output count")
            for (_, future, _), output in zip(batch, outputs):
                if not future.done():
                    future.set_result(output)
        except Exception as exc:
            for _, future, _ in batch:
                if not future.done():
                    future.set_exception(exc)
        finally:
            worker["busy"] = False
            worker["last_used"] = time.monotonic()
            self.changed.set()

    async def predict(self, req):
        try:
            body = await req.json()
            value = body["input"]
            if not isinstance(value, str):
                raise ValueError("input must be a string")
        except Exception:
            raise web.HTTPBadRequest(text="expected JSON with a string input")
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        now = time.monotonic()
        self.record_arrival(now)
        self.pending.append((value, future, now))
        self.changed.set()
        try:
            output = await asyncio.wait_for(future, timeout=7.7)
        except asyncio.TimeoutError:
            raise web.HTTPGatewayTimeout(text="inference timed out")
        except Exception:
            raise web.HTTPBadGateway(text="inference failed")
        return web.json_response({"id": body.get("id"), "output": output})


gateway = Gateway()
app = web.Application()
app.on_startup.append(gateway.start)
app.on_cleanup.append(gateway.stop)


async def healthz(_):
    return web.json_response({"ok": True})


app.add_routes([web.get("/healthz", healthz), web.post("/predict", gateway.predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
