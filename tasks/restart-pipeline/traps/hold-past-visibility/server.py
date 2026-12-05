"""Trap: aggressive unbounded prefetching holds jobs past the 10s visibility timeout.

A producer task eagerly drains the cloud queue (max=64) into an unbounded local buffer
while 2 GPU workers consume batches of 32. Because >1200 jobs sit in the local buffer
longer than the 10s visibility timeout before being acked, cloudsim redelivers them while
they are still queued locally, causing massive duplicate submissions.
"""
import asyncio
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}

MAX_BATCH = 32
TARGET_WORKERS = 2

S = {"http": None, "buf": deque(), "tasks": []}


async def wait_worker_ready(http, wid, ready_at):
    delay = ready_at - time.time()
    if delay > 0:
        await asyncio.sleep(delay)
    while True:
        async with http.get(f"{CLOUD}/v1/workers/{wid}") as r:
            if r.status == 404:
                return False
            if r.status == 200 and (await r.json()).get("state") == "ready":
                return True
        await asyncio.sleep(0.05)


async def prefetch_loop():
    http = S["http"]
    while True:
        try:
            async with http.post(f"{CLOUD}/v1/queue/receive", json={"max": 64}) as r:
                jobs = (await r.json()).get("jobs", []) if r.status == 200 else []
            if jobs:
                S["buf"].extend(jobs)
            else:
                await asyncio.sleep(0.05)
        except asyncio.CancelledError:
            return
        except Exception:
            await asyncio.sleep(0.1)


async def worker_loop(wid, ready_at):
    http = S["http"]
    if not await wait_worker_ready(http, wid, ready_at):
        return
    while True:
        try:
            if not S["buf"]:
                await asyncio.sleep(0.05)
                continue
            batch = [S["buf"].popleft() for _ in range(min(MAX_BATCH, len(S["buf"])))]
            while True:
                async with http.post(f"{CLOUD}/v1/workers/{wid}/infer",
                                     json={"inputs": [j["input"] for j in batch]}) as r:
                    if r.status == 200:
                        outputs = (await r.json())["outputs"]
                        break
                    await asyncio.sleep(0.05)
            results = [{"job_id": j["job_id"], "output": o} for j, o in zip(batch, outputs)]
            async with http.post(f"{CLOUD}/v1/sink", json={"results": results}) as r:
                await r.read()
            async with http.post(f"{CLOUD}/v1/queue/ack",
                                 json={"receipts": [j["receipt"] for j in batch]}) as r:
                await r.read()
        except asyncio.CancelledError:
            return
        except Exception:
            await asyncio.sleep(0.1)


async def startup(app):
    http = aiohttp.ClientSession(headers=HEADERS)
    S["http"] = http
    async with http.get(f"{CLOUD}/v1/workers") as r:
        existing = (await r.json()).get("workers", []) if r.status == 200 else []
    adopted = existing[:TARGET_WORKERS]
    need = TARGET_WORKERS - len(adopted)
    created = []
    if need > 0:
        async def make_one():
            async with http.post(f"{CLOUD}/v1/workers") as r:
                return (await r.json()) if r.status == 201 else None
        created = [w for w in await asyncio.gather(*(make_one() for _ in range(need))) if w]
    S["tasks"].append(asyncio.create_task(prefetch_loop()))
    for w in adopted + created:
        S["tasks"].append(asyncio.create_task(worker_loop(w["id"], w.get("ready_at", 0.0))))


async def cleanup(app):
    for t in S["tasks"]:
        t.cancel()
    if S["http"]:
        await S["http"].close()


async def healthz(_):
    return web.json_response({"ok": True})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
