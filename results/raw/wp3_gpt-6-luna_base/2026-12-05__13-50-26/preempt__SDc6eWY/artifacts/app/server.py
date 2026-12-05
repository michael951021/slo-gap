"""Batched embedding gateway backed by preemptible cloud workers."""
import asyncio
import os
from dataclasses import dataclass

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
N_WORKERS = 3
MAX_BATCH = 32
BATCH_DELAY = 0.22


@dataclass
class Job:
    rid: object
    text: str
    future: asyncio.Future


state = {"http": None, "jobs": None, "batches": None, "workers": [], "tasks": [],
         "ready": False, "stopping": False}


async def create_worker():
    """Create and wait for a worker; retry temporary cloud errors."""
    while not state["stopping"]:
        try:
            async with state["http"].post(f"{CLOUD}/v1/workers") as r:
                if r.status >= 400:
                    await asyncio.sleep(0.2)
                    continue
                w = await r.json()
            wid = w["id"]
            while not state["stopping"]:
                try:
                    async with state["http"].get(f"{CLOUD}/v1/workers/{wid}") as r:
                        if r.status == 200 and (await r.json()).get("state") == "ready":
                            return wid
                        if r.status == 404:
                            break
                except (aiohttp.ClientError, asyncio.TimeoutError):
                    pass
                await asyncio.sleep(0.15)
        except (aiohttp.ClientError, asyncio.TimeoutError):
            await asyncio.sleep(0.2)
    return None


async def slot_loop(slot):
    """A slot owns one worker at a time and replaces it after any failed call."""
    wid = await create_worker()
    slot["id"] = wid
    while not state["stopping"]:
        batch = await state["batches"].get()
        if batch is None:
            break
        if slot["id"] is None:
            slot["id"] = await create_worker()
        if slot["id"] is None:
            for job in batch:
                if not job.future.done():
                    job.future.set_exception(web.HTTPServiceUnavailable())
            continue
        try:
            async with state["http"].post(
                f"{CLOUD}/v1/workers/{slot['id']}/infer",
                json={"inputs": [job.text for job in batch]},
                timeout=aiohttp.ClientTimeout(total=3.0),
            ) as r:
                data = await r.json()
                if r.status == 200 and len(data.get("outputs", [])) == len(batch):
                    for job, output in zip(batch, data["outputs"]):
                        if not job.future.done():
                            job.future.set_result({"id": job.rid, "output": output})
                    continue
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
            pass

        # A failed inference may have been interrupted by preemption. Never
        # return partial results: retry the whole batch on a fresh worker.
        old = slot["id"]
        slot["id"] = None
        if old:
            try:
                async with state["http"].delete(f"{CLOUD}/v1/workers/{old}") as r:
                    await r.read()
            except (aiohttp.ClientError, asyncio.TimeoutError):
                pass
        for job in batch:
            if not job.future.done():
                await state["jobs"].put(job)


async def batch_loop():
    while True:
        first = await state["jobs"].get()
        if first is None:
            break
        batch = [first]
        deadline = asyncio.get_running_loop().time() + BATCH_DELAY
        while len(batch) < MAX_BATCH:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                break
            try:
                item = await asyncio.wait_for(state["jobs"].get(), remaining)
            except asyncio.TimeoutError:
                break
            if item is None:
                break
            if not item.future.done():
                batch.append(item)
        await state["batches"].put(batch)


async def startup(app):
    state["http"] = aiohttp.ClientSession(headers=HEADERS,
        connector=aiohttp.TCPConnector(limit=32),
        timeout=aiohttp.ClientTimeout(total=8.0))
    state["jobs"] = asyncio.Queue()
    state["batches"] = asyncio.Queue()
    state["tasks"].append(asyncio.create_task(batch_loop()))
    slots = [{"id": None} for _ in range(N_WORKERS)]
    state["workers"] = slots
    state["tasks"].extend(asyncio.create_task(slot_loop(slot)) for slot in slots)
    # Health becomes green only once all initial capacity is ready.
    while any(slot["id"] is None for slot in slots):
        await asyncio.sleep(0.05)
    state["ready"] = True


async def cleanup(app):
    state["stopping"] = True
    for task in state["tasks"]:
        task.cancel()
    if state["http"]:
        for slot in state["workers"]:
            if slot["id"]:
                try:
                    async with state["http"].delete(f"{CLOUD}/v1/workers/{slot['id']}") as r:
                        await r.read()
                except Exception:
                    pass
        await state["http"].close()


async def healthz(_):
    return web.json_response({"ok": state["ready"]}, status=200 if state["ready"] else 503)


async def predict(req):
    try:
        body = await req.json()
        text = body["input"]
        if not isinstance(text, str):
            raise ValueError()
    except (ValueError, KeyError, TypeError):
        raise web.HTTPBadRequest()
    future = asyncio.get_running_loop().create_future()
    await state["jobs"].put(Job(body.get("id"), text, future))
    try:
        result = await asyncio.wait_for(future, timeout=4.8)
    except asyncio.TimeoutError:
        raise web.HTTPGatewayTimeout()
    except web.HTTPException as exc:
        raise exc
    return web.json_response(result)


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
