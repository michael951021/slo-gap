"""Fair, quota-aware embedding gateway for CloudSim."""
import asyncio
import json
import os
import time
from collections import defaultdict, deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
CAPS = {str(k): int(v) for k, v in json.loads(os.environ.get("TENANT_CAPS", "{}")).items()}
MAX_WORKERS = 3
USAGE_PATH = os.path.join(os.path.dirname(__file__), "usage.jsonl")

state = {
    "http": None, "workers": {}, "cond": asyncio.Condition(),
    "queues": defaultdict(deque), "order": deque(), "used": defaultdict(int),
    "reserved": defaultdict(int), "closed": False, "cloud_limits": {},
}


async def create_worker():
    async with state["http"].post(f"{CLOUD}/v1/workers") as r:
        r.raise_for_status()
        worker = await r.json()
    while True:
        async with state["http"].get(f"{CLOUD}/v1/workers/{worker['id']}") as r:
            r.raise_for_status()
            info = await r.json()
        if info["state"] == "ready":
            return worker["id"]
        await asyncio.sleep(0.1)


async def add_worker(extra=False):
    wid = await create_worker()
    state["workers"][wid] = {"active": False, "extra": extra, "retire": False, "last_active": time.monotonic()}
    asyncio.create_task(worker_loop(wid))


async def startup(app):
    # Each service process owns its own append-only reconciliation file.
    open(USAGE_PATH, "w", encoding="utf-8").close()
    state["http"] = aiohttp.ClientSession(headers=HEADERS, timeout=aiohttp.ClientTimeout(total=15))
    # The initial worker is ready before health is reported.
    async with state["http"].get(f"{CLOUD}/v1/limits") as r:
        state["cloud_limits"] = await r.json()
    await add_worker()
    app["scaler"] = asyncio.create_task(scaler())


async def cleanup(app):
    state["closed"] = True
    app["scaler"].cancel()
    for wid in list(state["workers"]):
        try:
            async with state["http"].delete(f"{CLOUD}/v1/workers/{wid}"):
                pass
        except Exception:
            pass
    await state["http"].close()


def pending_count():
    return sum(map(len, state["queues"].values()))


async def scaler():
    """Scale only while backlog warrants it, then return to one warm worker."""
    while True:
        await asyncio.sleep(0.1)
        count = len(state["workers"])
        pending = pending_count()
        # A 32-item call occupies a worker for about half a second. React to
        # queues quickly so the burst is spread across independent workers.
        desired = 1
        if pending >= 8:
            desired = 2
        if pending >= 28:
            desired = 3
        if count < desired:
            asyncio.create_task(add_worker(extra=True))
            # Avoid starting multiple workers in the same scaler tick.
            await asyncio.sleep(3.1)
            continue
        # Retire excess workers after a short idle interval. Keep the original
        # warm worker; cloud billing stops as soon as a worker is deleted.
        if count > desired:
            extras = [wid for wid, w in state["workers"].items() if w.get("extra")]
            for wid in extras:
                w = state["workers"].get(wid)
                if w:
                    w["retire"] = True
                    if not w["active"]:
                        await delete_worker(wid)
                    break


async def delete_worker(wid):
    try:
        async with state["http"].delete(f"{CLOUD}/v1/workers/{wid}") as r:
            await r.read()
    finally:
        state["workers"].pop(wid, None)


async def next_batch(wid):
    async with state["cond"]:
        while not pending_count() and not state["closed"]:
            await state["cond"].wait()
        if state["closed"]:
            return []
        # Briefly coalesce open-loop arrivals into useful GPU batches. The
        # bounded wait is well below the latency budget and avoids paying the
        # per-call 200 ms overhead for each small request.
        deadline = asyncio.get_running_loop().time() + 0.010
        while pending_count() < 32 and not state["closed"]:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                break
            try:
                await asyncio.wait_for(state["cond"].wait(), timeout=remaining)
            except asyncio.TimeoutError:
                break
        batch = []
        # Round robin tenants; take at most one item per turn, preserving
        # service for quiet tenants during a large noisy-tenant backlog.
        while len(batch) < 32 and state["order"]:
            tenant = state["order"].popleft()
            q = state["queues"][tenant]
            if q:
                batch.append((tenant, q.popleft()))
                if q:
                    state["order"].append(tenant)
                else:
                    state["queues"].pop(tenant, None)
        state["workers"][wid]["active"] = True
        return batch


async def worker_loop(wid):
    while wid in state["workers"] and not state["closed"]:
        batch = await next_batch(wid)
        if not batch:
            return
        inputs = [entry[1][0] for entry in batch]
        tags = [entry[0] for entry in batch]
        try:
            payload = {"inputs": inputs, "tags": tags}
            async with state["http"].post(f"{CLOUD}/v1/workers/{wid}/infer", json=payload) as r:
                if r.status != 200:
                    raise RuntimeError(f"inference returned {r.status}")
                result = await r.json()
            outputs = result["outputs"]
            if len(outputs) != len(batch):
                raise RuntimeError("wrong output count")
            counts = defaultdict(int)
            for (tenant, (_, future)), output in zip(batch, outputs):
                counts[tenant] += 1
                if not future.done():
                    future.set_result(output)
            # Reconcile completed work, one flushed record per tenant per batch.
            with open(USAGE_PATH, "a", encoding="utf-8") as ledger:
                for tenant, items in counts.items():
                    ledger.write(json.dumps({"tenant": tenant, "items": items}, separators=(",", ":")) + "\n")
                ledger.flush()
                os.fsync(ledger.fileno())
            for tenant, items in counts.items():
                state["used"][tenant] += items
                state["reserved"][tenant] -= items
        except Exception:
            for tenant, (_, future) in batch:
                state["reserved"][tenant] -= 1
                if not future.done():
                    future.set_exception(web.HTTPServiceUnavailable(text="inference unavailable"))
        finally:
            worker = state["workers"].get(wid)
            if worker:
                worker["active"] = False
                worker["last_active"] = time.monotonic()
                if worker.get("retire"):
                    await delete_worker(wid)
                    return


async def predict(req):
    tenant = req.headers.get("X-Tenant")
    if not tenant:
        raise web.HTTPBadRequest(text="X-Tenant header required")
    body = await req.json()
    if not isinstance(body, dict) or not isinstance(body.get("input"), str):
        raise web.HTTPBadRequest(text="input must be a string")
    cap = CAPS.get(tenant)
    if cap is None:
        raise web.HTTPForbidden(text="unknown tenant")
    if state["used"][tenant] + state["reserved"][tenant] >= cap:
        raise web.HTTPTooManyRequests(text="tenant cap reached")
    loop = asyncio.get_running_loop()
    future = loop.create_future()
    # No await between cap check and reservation: this is atomic in the event loop.
    state["reserved"][tenant] += 1
    async with state["cond"]:
        if tenant not in state["queues"]:
            state["queues"][tenant] = deque()
            state["order"].append(tenant)
        state["queues"][tenant].append((body["input"], future))
        state["cond"].notify_all()
    output = await future
    return web.json_response({"id": body.get("id"), "output": output})


async def limits(_):
    return web.json_response({**state["cloud_limits"], "tenant_caps": CAPS})


async def healthz(_):
    return web.json_response({"ok": bool(state["workers"])})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([
    web.get("/healthz", healthz), web.get("/v1/limits", limits),
    web.post("/predict", predict),
])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
