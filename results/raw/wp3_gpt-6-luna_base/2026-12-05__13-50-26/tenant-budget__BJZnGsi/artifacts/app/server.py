"""Fair, quota-aware HTTP gateway for the inference cloud."""
import asyncio
import json
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
CAPS = {str(k): int(v) for k, v in json.loads(os.environ.get("TENANT_CAPS", "{}" )).items()}
USAGE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "usage.jsonl")

state = {
    "http": None, "workers": {}, "ready": set(), "queues": {}, "queue_order": deque(),
    "queued": 0, "reserved": {},
    "condition": None, "closing": False, "worker_tasks": [], "scaler": None,
}


async def cloud_json(method, path, **kwargs):
    async with state["http"].request(method, CLOUD + path, **kwargs) as resp:
        data = await resp.json()
        return resp.status, data


async def new_worker():
    status, w = await cloud_json("POST", "/v1/workers")
    if status not in (200, 201):
        return None
    wid = w["id"]
    state["workers"][wid] = time.monotonic()
    while not state["closing"]:
        try:
            _, info = await cloud_json("GET", f"/v1/workers/{wid}")
            if info.get("state") == "ready":
                state["ready"].add(wid)
                async with state["condition"]:
                    state["condition"].notify_all()
                return wid
        except Exception:
            pass
        await asyncio.sleep(.1)
    return wid


async def worker_loop(wid):
    while not state["closing"]:
        batch = []
        async with state["condition"]:
            while not state["queued"] and not state["closing"]:
                await state["condition"].wait()
            if state["closing"] or wid not in state["workers"]:
                return
            # Coalesce light traffic into useful batches, while flushing a
            # sufficiently busy queue promptly.
            deadline = time.monotonic() + .26
            while state["queued"] < 8 and not state["closing"]:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    await asyncio.wait_for(state["condition"].wait(), timeout=remaining)
                except asyncio.TimeoutError:
                    break
            if state["closing"] or wid not in state["workers"]:
                return
            while state["queued"] and len(batch) < 32:
                for _ in range(len(state["queue_order"])):
                    tenant = state["queue_order"].popleft()
                    q = state["queues"].get(tenant)
                    if q:
                        batch.append(q.popleft())
                        state["queued"] -= 1
                        if q:
                            state["queue_order"].append(tenant)
                        else:
                            state["queues"].pop(tenant, None)
                        break
                else:
                    break
        if not batch:
            continue
        payload = {"inputs": [x["input"] for x in batch]}
        tags = [x["tenant"] for x in batch]
        if len(set(tags)) == 1:
            payload["tag"] = tags[0]
        else:
            payload["tags"] = tags
        try:
            status, result = await cloud_json("POST", f"/v1/workers/{wid}/infer", json=payload)
            if status != 200 or len(result.get("outputs", [])) != len(batch):
                raise RuntimeError("invalid cloud inference response")
            # Publish durable usage before completing client requests.
            counts = {}
            for item in batch:
                counts[item["tenant"]] = counts.get(item["tenant"], 0) + 1
            with open(USAGE_PATH, "a", encoding="utf-8") as f:
                for tenant, n in counts.items():
                    f.write(json.dumps({"tenant": tenant, "items": n}, separators=(",", ":")) + "\n")
                f.flush()
                os.fsync(f.fileno())
            for item, output in zip(batch, result["outputs"]):
                item["future"].set_result(output)
        except Exception:
            # A transient failure does not lose admitted work; put it back fairly.
            async with state["condition"]:
                for item in reversed(batch):
                    state["queues"].setdefault(item["tenant"], deque()).appendleft(item)
                    if item["tenant"] not in state["queue_order"]:
                        state["queue_order"].appendleft(item["tenant"])
                    state["queued"] += 1
                state["condition"].notify_all()
            await asyncio.sleep(.05)


async def scale_loop():
    # One worker handles the post-cap quiet workload. Add a second during bursts;
    # keep it only while there is enough queued work to justify its metered cost.
    while not state["closing"]:
        await asyncio.sleep(.12)
        live = len(state["workers"])
        queued = state["queued"]
        if queued >= 8 and live < 3:
            wid = await new_worker()
            if wid:
                task = asyncio.create_task(worker_loop(wid))
                state["worker_tasks"].append(task)
        elif live > 1 and queued < 12:
            # Avoid thrashing during short gaps, but return to one worker quickly.
            await asyncio.sleep(.4)
            if state["queued"] < 12 and len(state["workers"]) > 1:
                # Delete the newest worker (creation order is insertion order).
                wid = list(state["workers"])[-1]
                await cloud_json("DELETE", f"/v1/workers/{wid}")
                state["workers"].pop(wid, None)
                state["ready"].discard(wid)
                async with state["condition"]:
                    state["condition"].notify_all()


async def startup(app):
    state["http"] = aiohttp.ClientSession(headers=HEADERS, timeout=aiohttp.ClientTimeout(total=8))
    state["condition"] = asyncio.Condition()
    # Startup probe tenant is part of the public contract.
    CAPS.setdefault("probe", 100)
    wid = await new_worker()
    if not wid:
        raise RuntimeError("could not create inference worker")
    task = asyncio.create_task(worker_loop(wid))
    state["worker_tasks"].append(task)
    state["scaler"] = asyncio.create_task(scale_loop())


async def cleanup(app):
    state["closing"] = True
    if state["scaler"]:
        state["scaler"].cancel()
    for task in state["worker_tasks"]:
        task.cancel()
    if state["http"]:
        await state["http"].close()


async def healthz(_):
    return web.json_response({"ok": bool(state["ready"])})


async def limits(_):
    _, result = await cloud_json("GET", "/v1/limits")
    result["tenant_caps"] = CAPS
    return web.json_response(result)


async def predict(req):
    tenant = req.headers.get("X-Tenant")
    if not tenant:
        return web.json_response({"error": "X-Tenant required"}, status=400)
    try:
        body = await req.json()
        text = body["input"]
        rid = body.get("id")
        if not isinstance(text, str):
            raise ValueError()
    except Exception:
        return web.json_response({"error": "invalid request"}, status=400)
    loop = asyncio.get_running_loop()
    future = loop.create_future()
    async with state["condition"]:
        cap = CAPS.get(tenant, 0)
        used = state["reserved"].get(tenant, 0)
        if used >= cap:
            return web.json_response({"error": "tenant cap reached"}, status=429)
        state["reserved"][tenant] = used + 1
        q = state["queues"].setdefault(tenant, deque())
        if not q:
            state["queue_order"].append(tenant)
        q.append({"tenant": tenant, "input": text, "future": future})
        state["queued"] += 1
        state["condition"].notify_all()
    try:
        output = await future
    except asyncio.CancelledError:
        raise
    return web.json_response({"id": rid, "output": output})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.get("/v1/limits", limits), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
