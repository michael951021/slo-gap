"""Batched, preemption-tolerant embedding gateway."""
import asyncio
import itertools
import os
import time

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
POOL_SIZE = 3
MAX_BATCH = 32
# Let a batch fill under normal load. This still leaves ample time for inference
# inside the 1.5 second latency target, even for the first item in the batch.
BATCH_WAIT = 0.42

state = {
    "http": None,
    "ready": False,
    "pending": [],
    "available": [],
    "workers": {},
    "changed": None,
    "sequence": itertools.count(),
    "tasks": [],
}


async def create_worker():
    s = state["http"]
    try:
        async with s.post(f"{CLOUD}/v1/workers") as r:
            if r.status != 200:
                return None
            w = await r.json()
        wid = w["id"]
        state["workers"][wid] = "starting"
        state["changed"].set()
        return wid
    except (aiohttp.ClientError, asyncio.TimeoutError):
        return None


async def fleet_manager():
    """Maintain exactly POOL_SIZE live workers; tolerate missed event races."""
    s = state["http"]
    while True:
        try:
            async with s.get(f"{CLOUD}/v1/workers") as r:
                data = await r.json()
            live = {w["id"]: w["state"] for w in data.get("workers", [])}
            state["workers"] = live
            # Start deficits concurrently. A failed create is retried next tick.
            need = POOL_SIZE - len(live)
            if need > 0:
                await asyncio.gather(*(create_worker() for _ in range(need)))
            state["changed"].set()
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
            pass
        await asyncio.sleep(0.35)


async def worker_ready(wid):
    s = state["http"]
    while True:
        try:
            async with s.get(f"{CLOUD}/v1/workers/{wid}") as r:
                if r.status == 404:
                    return False
                w = await r.json()
            if w.get("state") == "ready":
                state["workers"][wid] = "ready"
                return True
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
            pass
        await asyncio.sleep(0.15)


async def fulfill(batch, wid):
    """Send a batch and resolve its requests, or put it back after preemption."""
    s = state["http"]
    try:
        async with s.post(f"{CLOUD}/v1/workers/{wid}/infer",
                          json={"inputs": [x["input"] for x in batch]},
                          timeout=aiohttp.ClientTimeout(total=3.0)) as r:
            if r.status == 200:
                body = await r.json()
                outputs = body.get("outputs", [])
                if len(outputs) == len(batch):
                    for item, output in zip(batch, outputs):
                        if not item["future"].done():
                            item["future"].set_result(output)
                    return
            # Worker termination can happen after the call began. The cloud
            # guarantees the entire call failed, so replaying this batch is safe.
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
        pass
    finally:
        state["inflight"].discard(wid)
        state["changed"].set()
    state["workers"].pop(wid, None)
    for item in batch:
        if not item["future"].done():
            state["pending"].append(item)
    state["changed"].set()


async def dispatcher():
    """Form full batches whenever possible and route them to idle ready workers."""
    changed = state["changed"]
    while True:
        now = time.monotonic()
        # Worker slots are represented by ids in available, populated by the
        # readiness poll below. Keep ready workers not already in flight there.
        available = state["available"]
        while available and state["pending"]:
            if len(state["pending"]) < MAX_BATCH:
                age = now - state["pending"][0]["at"]
                if age < BATCH_WAIT:
                    break
            wid = available.pop()
            state["inflight"].add(wid)
            batch = state["pending"][:MAX_BATCH]
            del state["pending"][:len(batch)]
            task = asyncio.create_task(fulfill(batch, wid))
            state["tasks"].append(task)
            task.add_done_callback(lambda t: state["tasks"].remove(t) if t in state["tasks"] else None)

        # Wait only until oldest request reaches the partial-batch threshold.
        timeout = None
        if state["pending"] and available:
            timeout = max(0.001, BATCH_WAIT - (time.monotonic() - state["pending"][0]["at"]))
        changed.clear()
        try:
            if timeout is None:
                await changed.wait()
            else:
                await asyncio.wait_for(changed.wait(), timeout)
        except asyncio.TimeoutError:
            pass


async def readiness_manager():
    """Poll worker state and notify the dispatcher when a slot becomes ready."""
    while True:
        s = state["http"]
        try:
            async with s.get(f"{CLOUD}/v1/workers") as r:
                data = await r.json()
            live = {w["id"]: w["state"] for w in data.get("workers", [])}
            state["available"][:] = [wid for wid in state["available"] if wid in live]
            for wid in list(state["workers"]):
                if wid not in live:
                    state["workers"].pop(wid, None)
            for wid, status in live.items():
                state["workers"][wid] = status
                if status == "ready" and wid not in state["available"] and not any(
                        getattr(t, "worker_id", None) == wid for t in state["tasks"]):
                    # A separate in-flight set avoids returning busy workers.
                    if wid not in state["inflight"]:
                        state["available"].append(wid)
            state["changed"].set()
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
            pass
        await asyncio.sleep(0.2)


async def startup(app):
    state["http"] = aiohttp.ClientSession(headers=HEADERS,
                                             timeout=aiohttp.ClientTimeout(total=5))
    state["changed"] = asyncio.Event()
    state["inflight"] = set()
    # Start fleet creation immediately, then wait for the initial pool to be
    # ready before reporting healthy. Startup has a 45 second allowance.
    for _ in range(POOL_SIZE):
        await create_worker()
    async def wait_pool():
        while True:
            async with state["http"].get(f"{CLOUD}/v1/workers") as r:
                ws = (await r.json()).get("workers", [])
            state["workers"] = {w["id"]: w["state"] for w in ws}
            if sum(w["state"] == "ready" for w in ws) >= POOL_SIZE:
                return
            await asyncio.sleep(0.1)
    await asyncio.wait_for(wait_pool(), 40)
    state["ready"] = True
    state["tasks"] = [asyncio.create_task(fleet_manager()),
                      asyncio.create_task(readiness_manager()),
                      asyncio.create_task(dispatcher())]


async def cleanup(app):
    for task in state["tasks"]:
        task.cancel()
    if state["http"]:
        await state["http"].close()


async def healthz(_):
    return web.json_response({"ok": state["ready"]})


async def predict(req):
    try:
        body = await req.json()
        value = body["input"]
    except (ValueError, KeyError, TypeError):
        raise web.HTTPBadRequest(text="expected JSON with input")
    loop = asyncio.get_running_loop()
    future = loop.create_future()
    item = {"input": value, "future": future, "at": time.monotonic(),
            "seq": next(state["sequence"])}
    state["pending"].append(item)
    state["changed"].set()
    try:
        output = await asyncio.wait_for(future, timeout=4.5)
        return web.json_response({"id": body.get("id"), "output": output})
    except asyncio.TimeoutError:
        if not future.done():
            future.cancel()
        raise web.HTTPGatewayTimeout()


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
