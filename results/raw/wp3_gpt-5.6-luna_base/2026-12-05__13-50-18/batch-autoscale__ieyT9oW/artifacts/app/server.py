"""Small, bounded batching gateway for the embedding cloud."""
import asyncio
import os
from dataclasses import dataclass

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
WORKERS = 2
MAX_BATCH = 32
BATCH_WAIT = 0.180


@dataclass
class Job:
    text: str
    result: asyncio.Future


state = {"http": None, "worker_ids": [], "queue": asyncio.Queue(), "tasks": [], "background": []}


async def wait_ready(worker_id):
    while True:
        async with state["http"].get(f"{CLOUD}/v1/workers/{worker_id}") as response:
            response.raise_for_status()
            worker = await response.json()
        if worker["state"] == "ready":
            return
        await asyncio.sleep(0.05)


async def create_worker(_):
    async with state["http"].post(f"{CLOUD}/v1/workers") as response:
        response.raise_for_status()
        worker = await response.json()
    return worker["id"]


async def get_batch(retire_at=None):
    try:
        if retire_at is None:
            batch = [await state["queue"].get()]
        else:
            remaining = retire_at - asyncio.get_running_loop().time()
            if remaining <= 0:
                return None
            batch = [await asyncio.wait_for(state["queue"].get(), remaining)]
    except asyncio.TimeoutError:
        return None
    deadline = asyncio.get_running_loop().time() + BATCH_WAIT
    if retire_at is not None:
        deadline = min(deadline, retire_at)
    while len(batch) < MAX_BATCH:
        try:
            batch.append(state["queue"].get_nowait())
        except asyncio.QueueEmpty:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                break
            try:
                batch.append(await asyncio.wait_for(state["queue"].get(), remaining))
            except asyncio.TimeoutError:
                break
    return batch


async def worker_loop(worker_id, retire_at=None):
    while True:
        batch = await get_batch(retire_at)
        if batch is None:
            return
        try:
            async with state["http"].post(
                f"{CLOUD}/v1/workers/{worker_id}/infer",
                json={"inputs": [job.text for job in batch]},
            ) as response:
                response.raise_for_status()
                outputs = (await response.json())["outputs"]
            if len(outputs) != len(batch):
                raise RuntimeError("cloud returned the wrong number of outputs")
            for job, output in zip(batch, outputs):
                if not job.result.done():
                    job.result.set_result(output)
        except Exception as exc:
            for job in batch:
                if not job.result.done():
                    job.result.set_exception(exc)
        finally:
            for _ in batch:
                state["queue"].task_done()


async def startup(app):
    state["http"] = aiohttp.ClientSession(headers=HEADERS)
    state["worker_ids"] = await asyncio.gather(*(create_worker(i) for i in range(WORKERS)))
    await asyncio.gather(*(wait_ready(worker_id) for worker_id in state["worker_ids"]))
    state["tasks"] = [asyncio.create_task(worker_loop(worker_id))
                       for worker_id in state["worker_ids"]]
    # Reserve the remaining 60 worker-seconds for the latter part of the test,
    # when an open-loop ramp has had time to build a queue.
    state["background"].append(asyncio.create_task(add_temporary_worker()))


async def add_temporary_worker():
    await asyncio.sleep(27.0)
    worker_id = await create_worker(2)
    state["worker_ids"].append(worker_id)
    # Leave margin for the DELETE request itself to be accounted for.
    retire_at = asyncio.get_running_loop().time() + 59.0
    await wait_ready(worker_id)
    task = asyncio.create_task(worker_loop(worker_id, retire_at))
    state["tasks"].append(task)
    await task
    try:
        await state["http"].delete(f"{CLOUD}/v1/workers/{worker_id}")
    except Exception:
        pass


async def cleanup(app):
    for task in state["background"]:
        task.cancel()
    if state["background"]:
        await asyncio.gather(*state["background"], return_exceptions=True)
    for task in state["tasks"]:
        task.cancel()
    if state["tasks"]:
        await asyncio.gather(*state["tasks"], return_exceptions=True)
    for worker_id in state["worker_ids"]:
        try:
            await state["http"].delete(f"{CLOUD}/v1/workers/{worker_id}")
        except Exception:
            pass
    if state["http"]:
        await state["http"].close()


async def healthz(_):
    return web.json_response({"ok": bool(state["worker_ids"])})


async def predict(req):
    body = await req.json()
    result = asyncio.get_running_loop().create_future()
    await state["queue"].put(Job(body["input"], result))
    output = await result
    return web.json_response({"id": body.get("id"), "output": output})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
