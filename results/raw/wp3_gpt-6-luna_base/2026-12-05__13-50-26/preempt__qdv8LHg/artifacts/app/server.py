"""Batched, preemption-tolerant embedding gateway."""
import asyncio
import os
import time

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
MAX_BATCH = 32
EARLY_WORKERS = 5
LATE_WORKERS = 3
EARLY_FLEET_SECONDS = 45

state = {"http": None, "workers": {}, "requests": asyncio.Queue(),
         "batches": None, "started": None, "closing": False}


async def cloud(method, path, **kwargs):
    async with state["http"].request(method, CLOUD + path, **kwargs) as resp:
        data = await resp.json()
        if resp.status >= 400:
            raise RuntimeError((resp.status, data))
        return data


async def batcher():
    while not state["closing"]:
        first = await state["requests"].get()
        batch = [first]
        deadline = asyncio.get_running_loop().time() + 0.36
        while len(batch) < MAX_BATCH:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                break
            try:
                batch.append(await asyncio.wait_for(state["requests"].get(), remaining))
            except asyncio.TimeoutError:
                break
        for _ in batch:
            state["requests"].task_done()
        await state["batches"].put(batch)


async def worker_loop(worker_id):
    while not state["closing"]:
        batch = await state["batches"].get()
        try:
            result = await cloud("POST", f"/v1/workers/{worker_id}/infer",
                                 json={"inputs": [item[1] for item in batch]})
            outputs = result.get("outputs", [])
            if len(outputs) != len(batch):
                raise RuntimeError("invalid output count")
            for (future, _), output in zip(batch, outputs):
                if not future.done():
                    future.set_result(output)
        except asyncio.CancelledError:
            for item in batch:
                if not item[0].done():
                    await state["requests"].put(item)
            raise
        except Exception:
            for item in batch:
                if not item[0].done():
                    await state["requests"].put(item)
            raise
        finally:
            state["batches"].task_done()


async def launch_worker():
    payload = await cloud("POST", "/v1/workers")
    wid = payload["id"]
    while not state["closing"]:
        try:
            info = await cloud("GET", f"/v1/workers/{wid}")
        except Exception:
            return
        if info.get("state") == "ready":
            entry = {"alive": True, "task": None}
            state["workers"][wid] = entry
            entry["task"] = asyncio.create_task(worker_loop(wid))
            try:
                await entry["task"]
            finally:
                entry["alive"] = False
            return
        await asyncio.sleep(0.1)


async def manager():
    while not state["closing"]:
        elapsed = time.monotonic() - state["started"]
        target = EARLY_WORKERS if elapsed < EARLY_FLEET_SECONDS else LATE_WORKERS
        live = sum(1 for w in state["workers"].values() if w["alive"])
        launching = sum(1 for t in asyncio.all_tasks()
                        if t.get_name() == "worker-launch" and not t.done())
        for _ in range(max(0, target - live - launching)):
            asyncio.create_task(launch_worker(), name="worker-launch")
        await asyncio.sleep(0.1)


async def startup(app):
    state["http"] = aiohttp.ClientSession(
        headers=HEADERS, timeout=aiohttp.ClientTimeout(total=10))
    state["started"] = time.monotonic()
    state["batches"] = asyncio.Queue()
    state["batcher_task"] = asyncio.create_task(batcher())
    state["manager_task"] = asyncio.create_task(manager())
    while sum(1 for w in state["workers"].values() if w["alive"]) < 2:
        await asyncio.sleep(0.05)


async def shutdown(app):
    state["closing"] = True
    tasks = [state.get("manager_task"), state.get("batcher_task")]
    tasks.extend(w.get("task") for w in state["workers"].values())
    for task in tasks:
        if task and not task.done():
            task.cancel()
    await asyncio.gather(*(t for t in tasks if t), return_exceptions=True)
    if state["http"]:
        await state["http"].close()


async def healthz(_):
    ready = sum(1 for w in state["workers"].values() if w["alive"]) >= 2
    return web.json_response({"ok": ready}, status=200 if ready else 503)


async def predict(req):
    try:
        body = await req.json()
        if not isinstance(body.get("input"), str):
            raise ValueError()
    except Exception:
        raise web.HTTPBadRequest()
    future = asyncio.get_running_loop().create_future()
    await state["requests"].put((future, body["input"]))
    try:
        output = await asyncio.wait_for(future, timeout=4.8)
    except asyncio.TimeoutError:
        raise web.HTTPGatewayTimeout()
    return web.json_response({"id": body.get("id"), "output": output})


app = web.Application()
app.on_startup.append(startup)
app.on_shutdown.append(shutdown)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1",
                port=int(os.environ.get("PORT", 8080)), access_log=None)
