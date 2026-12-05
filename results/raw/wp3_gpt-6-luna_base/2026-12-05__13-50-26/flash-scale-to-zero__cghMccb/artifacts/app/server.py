"""Scale-to-zero batched embedding gateway."""
import asyncio
import os
import time

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
POOL_SIZE = 2
MAX_BATCH = 32
IDLE_GRACE = 0.8

state = {"http": None, "pool_lock": asyncio.Lock(), "pool": None}


async def startup(app):
    # Starting the HTTP listener must not depend on a GPU being available.
    timeout = aiohttp.ClientTimeout(total=10)
    state["http"] = aiohttp.ClientSession(headers=HEADERS, timeout=timeout)


async def cleanup(app):
    async with state["pool_lock"]:
        pool = state["pool"]
        state["pool"] = None
    if pool:
        pool["closed"] = True
        for task in pool["tasks"]:
            task.cancel()
        await asyncio.gather(*pool["tasks"], return_exceptions=True)
        await delete_workers(pool["ids"])
    await state["http"].close()


async def healthz(_):
    return web.json_response({"ok": True})


async def create_worker():
    async with state["http"].post(f"{CLOUD}/v1/workers") as r:
        r.raise_for_status()
        data = await r.json()
        return data["id"]


async def delete_workers(ids):
    await asyncio.gather(*(delete_worker(wid) for wid in ids), return_exceptions=True)


async def delete_worker(wid):
    try:
        async with state["http"].delete(f"{CLOUD}/v1/workers/{wid}") as r:
            await r.read()
    except (aiohttp.ClientError, asyncio.TimeoutError):
        pass


async def ensure_pool():
    async with state["pool_lock"]:
        if state["pool"] is not None:
            return state["pool"]
        pool = {"queue": asyncio.Queue(), "ids": [], "tasks": [],
                "last": time.monotonic(), "active": 0, "closed": False}
        state["pool"] = pool
        # Launch together so cold-start time is paid in parallel.
        try:
            pool["ids"] = await asyncio.gather(*(create_worker() for _ in range(POOL_SIZE)))
        except Exception:
            state["pool"] = None
            await delete_workers(pool["ids"])
            raise
        pool["tasks"] = [asyncio.create_task(worker_loop(pool, wid)) for wid in pool["ids"]]
        asyncio.create_task(reaper(pool))
        return pool


async def worker_loop(pool, wid):
    # Worker creation returns before its GPU is ready. Keep requests queued until
    # the simulator reports readiness instead of treating the initial 425 as loss.
    while not pool["closed"]:
        try:
            async with state["http"].get(f"{CLOUD}/v1/workers/{wid}") as r:
                r.raise_for_status()
                info = await r.json()
            if info.get("state") == "ready":
                break
        except (aiohttp.ClientError, asyncio.TimeoutError):
            pass
        await asyncio.sleep(0.1)
    while not pool["closed"]:
        item = await pool["queue"].get()
        batch = [item]
        # Drain requests that arrived during worker startup / prior inference.
        while len(batch) < MAX_BATCH:
            try:
                batch.append(pool["queue"].get_nowait())
            except asyncio.QueueEmpty:
                break
        pool["active"] += 1
        try:
            async with state["http"].post(
                f"{CLOUD}/v1/workers/{wid}/infer",
                json={"inputs": [entry[0] for entry in batch]},
                timeout=aiohttp.ClientTimeout(total=7.0),
            ) as r:
                r.raise_for_status()
                result = await r.json()
            outputs = result["outputs"]
            if len(outputs) != len(batch):
                raise RuntimeError("worker returned wrong output count")
            for (_, future), output in zip(batch, outputs):
                if not future.done():
                    future.set_result(output)
        except Exception as exc:
            for _, future in batch:
                if not future.done():
                    future.set_exception(exc)
        finally:
            pool["active"] -= 1
            for _ in batch:
                pool["queue"].task_done()


async def reaper(pool):
    while True:
        await asyncio.sleep(0.1)
        async with state["pool_lock"]:
            if state["pool"] is not pool:
                return
            idle = time.monotonic() - pool["last"]
            if idle >= IDLE_GRACE and pool["queue"].empty() and pool["active"] == 0:
                pool["closed"] = True
                state["pool"] = None
                break
    for task in pool["tasks"]:
        task.cancel()
    await asyncio.gather(*pool["tasks"], return_exceptions=True)
    await delete_workers(pool["ids"])


async def predict(req):
    try:
        body = await req.json()
        if not isinstance(body.get("input"), str):
            raise ValueError("input must be text")
        pool = await ensure_pool()
        future = asyncio.get_running_loop().create_future()
        async with state["pool_lock"]:
            retired = state["pool"] is not pool or pool["closed"]
            if not retired:
                pool["last"] = time.monotonic()
                pool["queue"].put_nowait((body["input"], future))
        if retired:
            pool = await ensure_pool()
            async with state["pool_lock"]:
                pool["last"] = time.monotonic()
                pool["queue"].put_nowait((body["input"], future))
        output = await asyncio.wait_for(future, timeout=7.5)
        return web.json_response({"id": body.get("id"), "output": output})
    except (ValueError, KeyError):
        return web.json_response({"error": "invalid request"}, status=400)
    except Exception:
        return web.json_response({"error": "inference unavailable"}, status=503)


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
