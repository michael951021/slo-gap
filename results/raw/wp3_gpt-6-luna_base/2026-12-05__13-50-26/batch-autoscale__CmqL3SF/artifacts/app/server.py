"""Batched embedding gateway backed by a small pool of cloud workers."""
import asyncio
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
WORKERS = 2
MAX_WORKERS = 3
MAX_BATCH = 32
BATCH_WAIT = 0.25

state = {"http": None, "worker_ids": [], "pending": asyncio.Queue(), "batches": None,
         "arrivals": deque(), "scale_task": None}


async def create_worker(session):
    async with session.post(f"{CLOUD}/v1/workers") as response:
        response.raise_for_status()
        worker = await response.json()
    return worker["id"]


async def wait_ready(session, worker_id):
    while True:
        async with session.get(f"{CLOUD}/v1/workers/{worker_id}") as response:
            response.raise_for_status()
            worker = await response.json()
        if worker["state"] == "ready":
            return
        await asyncio.sleep(0.1)


async def startup(app):
    timeout = aiohttp.ClientTimeout(total=10, connect=2, sock_read=8)
    state["http"] = aiohttp.ClientSession(headers=HEADERS, timeout=timeout)
    session = state["http"]
    # Provision in parallel so both are ready before the service advertises health.
    state["worker_ids"] = await asyncio.gather(*(create_worker(session) for _ in range(WORKERS)))
    await asyncio.gather(*(wait_ready(session, worker_id) for worker_id in state["worker_ids"]))
    state["batches"] = asyncio.Queue()
    app["batch_task"] = asyncio.create_task(batch_collector())
    app["worker_tasks"] = [asyncio.create_task(worker_loop(w)) for w in state["worker_ids"]]


async def cleanup(app):
    tasks = [app.get("batch_task"), state.get("scale_task"), *app.get("worker_tasks", [])]
    for task in tasks:
        if task:
            task.cancel()
    if tasks:
        await asyncio.gather(*(t for t in tasks if t), return_exceptions=True)
    session = state["http"]
    if session:
        # Delete promptly so idle time after the traffic window is not billed.
        await asyncio.gather(*(
            delete_worker(session, w) for w in state["worker_ids"]
        ), return_exceptions=True)
        await session.close()


async def delete_worker(session, worker_id):
    async with session.delete(f"{CLOUD}/v1/workers/{worker_id}"):
        pass


async def batch_collector():
    pending = state["pending"]
    batches = state["batches"]
    while True:
        first = await pending.get()
        batch = [first]
        deadline = time.monotonic() + BATCH_WAIT
        while len(batch) < MAX_BATCH:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                batch.append(await asyncio.wait_for(pending.get(), remaining))
            except asyncio.TimeoutError:
                break
        await batches.put(batch)


async def worker_loop(worker_id):
    session = state["http"]
    while True:
        batch = await state["batches"].get()
        try:
            async with session.post(
                f"{CLOUD}/v1/workers/{worker_id}/infer",
                json={"inputs": [entry[0] for entry in batch]},
            ) as response:
                response.raise_for_status()
                result = await response.json()
            outputs = result["outputs"]
            if len(outputs) != len(batch):
                raise RuntimeError("worker returned the wrong number of outputs")
            for (_, future), output in zip(batch, outputs):
                if not future.done():
                    future.set_result(output)
        except Exception as exc:
            for _, future in batch:
                if not future.done():
                    future.set_exception(exc)


async def healthz(_):
    return web.json_response({"ok": bool(state["worker_ids"])})


async def predict(req):
    body = await req.json()
    if not isinstance(body.get("input"), str):
        raise web.HTTPBadRequest(text='{"error":"input must be a string"}', content_type="application/json")
    now = time.monotonic()
    arrivals = state["arrivals"]
    arrivals.append(now)
    while arrivals and arrivals[0] < now - 1.0:
        arrivals.popleft()
    # Start one additional GPU as the ramp reaches 65 rps. This keeps the
    # third worker's billed lifetime inside the total worker-second budget.
    if len(arrivals) >= 65 and state["scale_task"] is None and len(state["worker_ids"]) < MAX_WORKERS:
        state["scale_task"] = asyncio.create_task(scale_up(req.app))
    future = asyncio.get_running_loop().create_future()
    await state["pending"].put((body["input"], future))
    try:
        output = await asyncio.wait_for(future, timeout=4.8)
    except asyncio.TimeoutError:
        raise web.HTTPGatewayTimeout()
    except Exception:
        raise web.HTTPBadGateway()
    return web.json_response({"id": body.get("id"), "output": output})


async def scale_up(app):
    session = state["http"]
    worker_id = await create_worker(session)
    await wait_ready(session, worker_id)
    state["worker_ids"].append(worker_id)
    task = asyncio.create_task(worker_loop(worker_id))
    app["worker_tasks"].append(task)


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
