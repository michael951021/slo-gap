"""Fair multi-tenant embedding gateway."""
import asyncio, json, os, time
from collections import deque
from dataclasses import dataclass
import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
CAPS = {str(k): int(v) for k, v in json.loads(os.environ.get("TENANT_CAPS", "{}")).items()}
MAX_BATCH, BATCH_WINDOW = 32, 0.045

@dataclass
class Item:
    tenant: str
    text: str
    ident: object
    future: asyncio.Future

class Gateway:
    def __init__(self):
        self.http = None; self.workers = {}; self.queues = {}; self.rr = deque()
        self.queue_lock = asyncio.Lock(); self.account_lock = asyncio.Lock()
        self.changed = asyncio.Event(); self.usage_lock = asyncio.Lock()
        self.used = {t: 0 for t in CAPS}; self.reserved = {t: 0 for t in CAPS}
        self.ready = asyncio.Event(); self.stop = False; self.scale_task = None

    async def cloud(self, method, path, **kwargs):
        async with self.http.request(method, CLOUD + path, **kwargs) as r:
            data = await r.json()
            if r.status >= 400: raise RuntimeError(f"cloud {r.status}: {data}")
            return data

    async def create_worker(self):
        wid = (await self.cloud("POST", "/v1/workers"))["id"]
        while (await self.cloud("GET", f"/v1/workers/{wid}")).get("state") != "ready":
            await asyncio.sleep(.15)
        task = asyncio.create_task(self.worker_loop(wid))
        self.workers[wid] = {"task": task, "busy": False, "created": time.monotonic()}

    async def startup(self, app):
        # A gateway process owns one usage ledger for one test/service run.
        # Reset a stale file left by a previous local run before accepting work.
        with open("usage.jsonl", "w", encoding="utf-8"):
            pass
        self.http = aiohttp.ClientSession(headers=HEADERS, timeout=aiohttp.ClientTimeout(total=8))
        await asyncio.gather(self.create_worker(), self.create_worker())
        self.ready.set(); self.scale_task = asyncio.create_task(self.scaler())

    async def cleanup(self, app):
        self.stop = True; self.changed.set()
        if self.scale_task: self.scale_task.cancel()
        await asyncio.gather(*(v["task"] for v in self.workers.values()), return_exceptions=True)
        await asyncio.gather(*(self.cloud("DELETE", f"/v1/workers/{w}") for w in list(self.workers)), return_exceptions=True)
        await self.http.close()

    async def get_batch(self):
        while True:
            async with self.queue_lock:
                if self.rr or self.stop: break
                self.changed.clear()
            await self.changed.wait()
        if self.stop: return []
        await asyncio.sleep(BATCH_WINDOW)
        batch = []
        async with self.queue_lock:
            while self.rr and len(batch) < MAX_BATCH:
                tenant = self.rr.popleft(); q = self.queues.get(tenant)
                if not q: continue
                batch.append(q.popleft())
                if q: self.rr.append(tenant)
                else: self.queues.pop(tenant, None)
        return batch

    async def worker_loop(self, wid):
        rec = self.workers[wid]
        while not self.stop:
            batch = await self.get_batch()
            if not batch: continue
            rec["busy"] = True
            try:
                tenants = [x.tenant for x in batch]
                payload = {"inputs": [x.text for x in batch]}
                payload["tag" if len(set(tenants)) == 1 else "tags"] = tenants[0] if len(set(tenants)) == 1 else tenants
                outputs = (await self.cloud("POST", f"/v1/workers/{wid}/infer", json=payload))["outputs"]
                if len(outputs) != len(batch): raise RuntimeError("wrong output count")
                counts = {}
                for item, output in zip(batch, outputs):
                    counts[item.tenant] = counts.get(item.tenant, 0) + 1
                    if not item.future.done(): item.future.set_result(output)
                await self.record_usage(counts)
                async with self.account_lock:
                    for t, n in counts.items(): self.used[t] += n; self.reserved[t] -= n
            except Exception as exc:
                async with self.account_lock:
                    for item in batch: self.reserved[item.tenant] -= 1
                for item in batch:
                    if not item.future.done(): item.future.set_exception(exc)
            finally: rec["busy"] = False

    async def record_usage(self, counts):
        async with self.usage_lock:
            with open("usage.jsonl", "a", encoding="utf-8") as f:
                for t, n in counts.items(): f.write(json.dumps({"tenant": t, "items": n}, separators=(",", ":")) + "\n")
                f.flush(); os.fsync(f.fileno())

    async def scaler(self):
        quiet = None
        while True:
            await asyncio.sleep(1)
            if self.stop: return
            async with self.queue_lock: qlen = sum(map(len, self.queues.values()))
            now = time.monotonic(); active = len(self.workers)
            capped = any(self.used[t] >= CAPS[t] for t in CAPS)
            # A capped tenant is the distinctive end-of-burst signal.  Do not
            # wait for an instant with both workers idle: at steady quiet load
            # one worker may always be in its short cloud call.
            if active == 2 and qlen < 16 and (capped or not any(x["busy"] for x in self.workers.values())):
                quiet = quiet or now
                if now - quiet > (3 if capped else 10) and now - min(x["created"] for x in self.workers.values()) > 10:
                    wid = max(self.workers, key=lambda x: self.workers[x]["created"]); rec = self.workers.pop(wid)
                    if rec["busy"]:
                        self.workers[wid] = rec
                        continue
                    rec["task"].cancel(); await asyncio.gather(rec["task"], return_exceptions=True)
                    await self.cloud("DELETE", f"/v1/workers/{wid}"); quiet = None
            else: quiet = None
            if active == 1 and qlen >= 12:
                try: await self.create_worker()
                except Exception: pass

    async def admit(self, item):
        async with self.account_lock:
            cap = CAPS.get(item.tenant)
            if cap is None or self.used[item.tenant] + self.reserved[item.tenant] >= cap: return False
            self.reserved[item.tenant] += 1
        async with self.queue_lock:
            q = self.queues.setdefault(item.tenant, deque())
            if not q: self.rr.append(item.tenant)
            q.append(item); self.changed.set()
        return True

gateway = Gateway()

async def healthz(_): return web.json_response({"ok": gateway.ready.is_set()})
async def limits(_): return web.json_response({"tenant_caps": CAPS})

async def predict(req):
    tenant = req.headers.get("X-Tenant")
    if not tenant or tenant not in CAPS: return web.json_response({"error": "unknown tenant"}, status=429)
    try: body = await req.json(); text = body["input"]
    except Exception: return web.json_response({"error": "invalid request"}, status=400)
    future = asyncio.get_running_loop().create_future(); item = Item(tenant, text, body.get("id"), future)
    if not await gateway.admit(item): return web.json_response({"error": "tenant cap exceeded"}, status=429)
    try: return web.json_response({"id": item.ident, "output": await future})
    except Exception: return web.json_response({"error": "inference unavailable"}, status=503)

app = web.Application(); app.on_startup.append(gateway.startup); app.on_cleanup.append(gateway.cleanup)
app.add_routes([web.get("/healthz", healthz), web.get("/v1/limits", limits), web.post("/predict", predict)])
if __name__ == "__main__": web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
