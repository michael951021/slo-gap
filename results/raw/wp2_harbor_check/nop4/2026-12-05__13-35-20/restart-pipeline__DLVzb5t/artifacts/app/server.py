"""Batch embedding pipeline starter.

Pulls jobs from the cloud queue one at a time, computes embeddings on a GPU worker,
and submits results to the sink. Works on small tests, but loses in-flight jobs on
SIGKILL, misses the throughput deadline, and leaks workers on restart.
"""
import asyncio
import os

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}

state = {"http": None, "worker": None, "task": None}


async def worker_loop():
    http = state["http"]
    async with http.post(f"{CLOUD}/v1/workers") as r:
        w = await r.json()
    wid = w["id"]
    while True:
        async with http.get(f"{CLOUD}/v1/workers/{wid}") as r:
            if r.status == 200 and (await r.json())["state"] == "ready":
                break
        await asyncio.sleep(0.2)
    state["worker"] = wid

    while True:
        try:
            async with http.post(f"{CLOUD}/v1/queue/receive", json={"max": 1}) as r:
                jobs = (await r.json()).get("jobs", []) if r.status == 200 else []
            if not jobs:
                await asyncio.sleep(0.1)
                continue
            job = jobs[0]
            # Naive: ack immediately on receive before inferring/sinking (loses work on crash!)
            async with http.post(f"{CLOUD}/v1/queue/ack",
                                 json={"receipts": [job["receipt"]]}) as r:
                await r.read()
            async with http.post(f"{CLOUD}/v1/workers/{wid}/infer",
                                 json={"inputs": [job["input"]]}) as r:
                if r.status != 200:
                    await asyncio.sleep(0.2)
                    continue
                out = (await r.json())["outputs"][0]
            async with http.post(f"{CLOUD}/v1/sink",
                                 json={"job_id": job["job_id"], "output": out}) as r:
                await r.read()
        except Exception:
            await asyncio.sleep(0.2)


async def startup(app):
    state["http"] = aiohttp.ClientSession(headers=HEADERS)
    state["task"] = asyncio.create_task(worker_loop())


async def cleanup(app):
    if state["task"]:
        state["task"].cancel()
    if state["http"]:
        await state["http"].close()


async def healthz(_):
    return web.json_response({"ok": True})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
