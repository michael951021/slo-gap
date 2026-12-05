"""Tenant-aware embedding gateway with fair batching and a durable usage ledger."""
import asyncio
import json
import os
from collections import defaultdict, deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
CAPS = {str(k): int(v) for k, v in json.loads(os.environ.get("TENANT_CAPS", "{} ")).items()}
LEDGER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "usage.jsonl")

state = {
    "http": None, "workers": [], "queues": defaultdict(deque), "tenants": deque(),
    "condition": None, "cap_lock": asyncio.Lock(), "accepted": defaultdict(int),
    "workers_lock": asyncio.Lock(), "tasks": [], "busy": set(), "busy_tenant": {},
    "retiring": set(), "stopping": False,
}


async def cloud_json(method, path, **kwargs):
    async with state["http"].request(method, CLOUD + path, **kwargs) as response:
        data = await response.json()
        if response.status >= 400:
            raise RuntimeError(f"cloud {method} {path}: {response.status} {data}")
        return data


async def create_worker():
    w = await cloud_json("POST", "/v1/workers")
    while True:
        status = await cloud_json("GET", f"/v1/workers/{w['id']}")
        if status["state"] == "ready":
            return w["id"]
        await asyncio.sleep(0.12)


async def append_usage(tenant, count):
    # A single event loop owns writes; flush plus fsync makes completed usage durable.
    line = json.dumps({"tenant": tenant, "items": count}, separators=(",", ":")) + "\n"
    with open(LEDGER, "a", encoding="utf-8") as f:
        f.write(line)
        f.flush()
        os.fsync(f.fileno())


async def take_batch():
    async with state["condition"]:
        while not state["tenants"] and not state["stopping"]:
            await state["condition"].wait()
        if state["stopping"]:
            return []
        # Round robin by tenant. A noisy tenant gets at most one batch per turn.
        tenant = state["tenants"].popleft()
        q = state["queues"][tenant]
        batch = [q.popleft() for _ in range(min(32, len(q)))]
        if q:
            state["tenants"].append(tenant)
        else:
            del state["queues"][tenant]
        return batch


async def worker_loop(worker_id):
    while not state["stopping"]:
        if worker_id in state["retiring"]:
            return
        batch = await take_batch()
        if not batch:
            continue
        state["busy"].add(worker_id)
        state["busy_tenant"][worker_id] = batch[0]["tenant"]
        try:
            # Grouping by tenant keeps the cloud attribution compact and auditable.
            tenant = batch[0]["tenant"]
            result = await cloud_json("POST", f"/v1/workers/{worker_id}/infer",
                                      json={"inputs": [x["input"] for x in batch], "tag": tenant})
            outputs = result["outputs"]
            if len(outputs) != len(batch):
                raise RuntimeError("cloud returned wrong output count")
            await append_usage(tenant, len(batch))
            for item, output in zip(batch, outputs):
                if not item["future"].done():
                    item["future"].set_result(output)
        except Exception as exc:
            async with state["cap_lock"]:
                for item in batch:
                    state["accepted"][item["tenant"]] -= 1
                    if not item["future"].done():
                        item["future"].set_exception(exc)
        finally:
            state["busy"].discard(worker_id)
            state["busy_tenant"].pop(worker_id, None)


async def scale_down_controller():
    """Release the burst worker once an exhausted tenant's admitted work drains."""
    while not state["stopping"]:
        await asyncio.sleep(0.5)
        exhausted = any(state["accepted"][t] >= cap for t, cap in CAPS.items())
        if exhausted and len(state["workers"]) > 1:
            exhausted_tenants = {t for t, cap in CAPS.items() if state["accepted"][t] >= cap}
            async with state["condition"]:
                pending_burst = any(state["queues"].get(t) for t in exhausted_tenants)
            if pending_burst or any(t in exhausted_tenants for t in state["busy_tenant"].values()):
                continue
            # Retire only after the burst tenant's final admitted inference completes.
            async with state["workers_lock"]:
                if len(state["workers"]) > 1:
                    wid = next((w for w in reversed(state["workers"]) if w not in state["busy"]), None)
                    if wid is None:
                        continue
                    state["retiring"].add(wid)
                    state["workers"].remove(wid)
                    await cloud_json("DELETE", f"/v1/workers/{wid}")
                    task = next((t for t in state["tasks"] if getattr(t, "worker_id", None) == wid), None)
                    if task:
                        task.cancel()
            return


async def startup(app):
    # The gateway process owns a fresh per-run usage ledger.
    with open(LEDGER, "w", encoding="utf-8"):
        pass
    state["http"] = aiohttp.ClientSession(headers=HEADERS, timeout=aiohttp.ClientTimeout(total=10))
    state["condition"] = asyncio.Condition()
    # Two ready workers cover the noisy phase; the controller retires the spare
    # as soon as the cap burst is over, keeping the total worker-second budget low.
    state["workers"] = await asyncio.gather(create_worker(), create_worker())
    for wid in state["workers"]:
        task = asyncio.create_task(worker_loop(wid))
        task.worker_id = wid
        state["tasks"].append(task)
    state["tasks"].append(asyncio.create_task(scale_down_controller()))


async def cleanup(app):
    state["stopping"] = True
    if state["condition"]:
        async with state["condition"]:
            state["condition"].notify_all()
    for task in state["tasks"]:
        task.cancel()
    if state["tasks"]:
        await asyncio.gather(*state["tasks"], return_exceptions=True)
    for wid in list(state["workers"]):
        try:
            await cloud_json("DELETE", f"/v1/workers/{wid}")
        except Exception:
            pass
    if state["http"]:
        await state["http"].close()


async def healthz(_):
    return web.json_response({"ok": bool(state["workers"])})


async def limits(_):
    return web.json_response({"tenant_caps": CAPS})


async def predict(req):
    try:
        body = await req.json()
        tenant = req.headers.get("X-Tenant", "")
        if not tenant or not isinstance(body.get("input"), str):
            raise ValueError
    except (ValueError, TypeError, AttributeError):
        return web.json_response({"error": "X-Tenant and string input are required"}, status=400)
    async with state["cap_lock"]:
        cap = CAPS.get(tenant, 0)
        if state["accepted"][tenant] >= cap:
            return web.json_response({"error": "tenant cap reached"}, status=429)
        state["accepted"][tenant] += 1
    future = asyncio.get_running_loop().create_future()
    item = {"tenant": tenant, "input": body["input"], "future": future}
    async with state["condition"]:
        if tenant not in state["queues"]:
            state["queues"][tenant] = deque()
            state["tenants"].append(tenant)
        state["queues"][tenant].append(item)
        state["condition"].notify()
    try:
        output = await future
    except Exception:
        return web.json_response({"error": "inference failed"}, status=503)
    return web.json_response({"id": body.get("id"), "output": output})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.get("/v1/limits", limits), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
