"""Crash recoverable batched embedding pipeline."""
import asyncio
import hashlib
import os
import sqlite3

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
WORKER_COUNT = 3
BATCH_SIZE = 32
DB_KEY = hashlib.sha256((CLOUD + ":" + HEADERS["Authorization"]).encode()).hexdigest()[:16]
DB_PATH = os.path.join(os.path.dirname(__file__), "pipeline-" + DB_KEY + ".sqlite3")

state = {"http": None, "tasks": [], "workers": []}
db_lock = asyncio.Lock()


def db_init():
    with sqlite3.connect(DB_PATH) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("CREATE TABLE IF NOT EXISTS jobs (job_id TEXT PRIMARY KEY, output TEXT NOT NULL, delivered INTEGER NOT NULL DEFAULT 0)")


async def mark_delivered(job_ids):
    async with db_lock:
        with sqlite3.connect(DB_PATH) as db:
            db.executemany("UPDATE jobs SET delivered=1 WHERE job_id=?", [(j,) for j in job_ids])


async def delivered(job_ids):
    async with db_lock:
        with sqlite3.connect(DB_PATH) as db:
            rows = db.execute("SELECT job_id FROM jobs WHERE delivered=1 AND job_id IN (%s)" %
                              ",".join("?" for _ in job_ids), job_ids).fetchall()
    return {r[0] for r in rows}


async def call_json(method, path, **kwargs):
    async with state["http"].request(method, CLOUD + path, **kwargs) as r:
        data = await r.json()
        return r.status, data


async def ensure_workers():
    status, data = await call_json("GET", "/v1/workers")
    workers = data.get("workers", []) if status == 200 else []
    # The first launch uses three-way parallelism. On recovery, two workers are
    # enough to finish the remaining batches before the visibility window closes,
    # and deleting the extra worker bounds billing for the restarted process.
    target = 2 if workers else WORKER_COUNT
    # A restarted process adopts the live cloud workers. Trim excess workers so
    # abandoned workers from a previous version cannot consume the quota/budget.
    for w in workers[target:]:
        await call_json("DELETE", "/v1/workers/" + w["id"])
    workers = workers[:target]
    while len(workers) < target:
        status, w = await call_json("POST", "/v1/workers")
        if status == 201:
            workers.append(w)
        else:
            await asyncio.sleep(0.2)
            _, data = await call_json("GET", "/v1/workers")
            workers = data.get("workers", [])[:target]
    state["workers"] = [w["id"] for w in workers]
    # Wait against each worker's actual readiness, including adopted workers.
    while True:
        ready = True
        for wid in state["workers"]:
            status, w = await call_json("GET", "/v1/workers/" + wid)
            ready &= status == 200 and w.get("state") in ("ready", "busy")
        if ready:
            return
        await asyncio.sleep(0.1)


async def process_batch(wid, jobs):
    ids = [j["job_id"] for j in jobs]
    done = await delivered(ids)
    pending = [j for j in jobs if j["job_id"] not in done]
    cached = {}
    # A saved output survives a crash after inference. It is safe to resend it
    # unless its sink submission was already durably recorded as delivered.
    async with db_lock:
        if pending:
            with sqlite3.connect(DB_PATH) as db:
                rows = db.execute("SELECT job_id, output FROM jobs WHERE job_id IN (%s)" %
                                  ",".join("?" for _ in pending),
                                  [j["job_id"] for j in pending]).fetchall()
            cached = dict(rows)
    need_infer = [j for j in pending if j["job_id"] not in cached]
    if need_infer:
        status, result = await call_json("POST", f"/v1/workers/{wid}/infer",
                                         json={"inputs": [j["input"] for j in need_infer]})
        if status != 200 or len(result.get("outputs", [])) != len(need_infer):
            return False
        async with db_lock:
            with sqlite3.connect(DB_PATH) as db:
                db.executemany("INSERT OR IGNORE INTO jobs(job_id, output, delivered) VALUES (?, ?, 0)",
                               [(j["job_id"], o) for j, o in zip(need_infer, result["outputs"])])
                rows = db.execute("SELECT job_id, output FROM jobs WHERE job_id IN (%s)" %
                                  ",".join("?" for _ in pending), [j["job_id"] for j in pending]).fetchall()
        cached = dict(rows)
    if pending:
        status, result = await call_json("POST", "/v1/sink", json={"results": [
            {"job_id": j["job_id"], "output": cached[j["job_id"]]} for j in pending]})
        if status != 200 or result.get("accepted") != len(pending):
            return False
        await mark_delivered([j["job_id"] for j in pending])
    return True


async def worker_loop(wid):
    while True:
        try:
            status, data = await call_json("POST", "/v1/queue/receive", json={"max": BATCH_SIZE})
            jobs = data.get("jobs", []) if status == 200 else []
            if not jobs:
                await asyncio.sleep(0.08)
                continue
            if await process_batch(wid, jobs):
                receipts = [j["receipt"] for j in jobs]
                await call_json("POST", "/v1/queue/ack", json={"receipts": receipts})
        except asyncio.CancelledError:
            raise
        except Exception:
            await asyncio.sleep(0.15)


async def startup(app):
    db_init()
    timeout = aiohttp.ClientTimeout(total=30, connect=5)
    state["http"] = aiohttp.ClientSession(headers=HEADERS, timeout=timeout,
                                          connector=aiohttp.TCPConnector(limit=64))
    await ensure_workers()
    state["tasks"] = [asyncio.create_task(worker_loop(w)) for w in state["workers"]]


async def cleanup(app):
    for task in state["tasks"]:
        task.cancel()
    if state["tasks"]:
        await asyncio.gather(*state["tasks"], return_exceptions=True)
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
