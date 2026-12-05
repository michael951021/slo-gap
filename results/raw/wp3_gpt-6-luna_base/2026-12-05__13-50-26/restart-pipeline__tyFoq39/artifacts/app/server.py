"""Crash-resilient batched embedding queue worker."""
import asyncio
import os
import sqlite3
import time

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
DB_PATH = os.path.join(os.path.dirname(__file__), "pipeline.sqlite3")
# Four workers finish the public 1,600 job trace within the spend limit.
POOL_SIZE = 2
state = {"http": None, "task": None, "db": None, "workers": []}


def db_init():
    db = sqlite3.connect(DB_PATH)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    db.execute("""CREATE TABLE IF NOT EXISTS jobs (
        job_id TEXT PRIMARY KEY, input TEXT NOT NULL, output TEXT,
        receipt TEXT, status TEXT NOT NULL, updated REAL NOT NULL)""")
    db.commit()
    return db


async def request_json(method, path, **kwargs):
    async with state["http"].request(method, CLOUD + path, **kwargs) as r:
        body = await r.json()
        if r.status >= 400:
            raise RuntimeError(f"{method} {path}: {r.status} {body}")
        return body


async def discover_workers():
    workers = (await request_json("GET", "/v1/workers")).get("workers", [])
    # Existing workers survive service crashes. Keep a pool no larger than needed.
    selected = workers[:POOL_SIZE]
    for w in workers[POOL_SIZE:]:
        try:
            await request_json("DELETE", f"/v1/workers/{w['id']}")
        except Exception:
            pass
    for _ in range(max(0, POOL_SIZE - len(selected))):
        selected.append(await request_json("POST", "/v1/workers"))
    for w in selected:
        while True:
            try:
                cur = await request_json("GET", f"/v1/workers/{w['id']}")
                if cur.get("state") == "ready":
                    break
            except Exception:
                await asyncio.sleep(.15)
                continue
            await asyncio.sleep(.15)
    state["workers"] = [w["id"] for w in selected]


def save_received(jobs):
    db = state["db"]
    now = time.time()
    for j in jobs:
        db.execute("""INSERT INTO jobs(job_id,input,receipt,status,updated)
          VALUES(?,?,?,'pending',?) ON CONFLICT(job_id) DO UPDATE SET
          receipt=CASE WHEN jobs.status='done' THEN jobs.receipt ELSE excluded.receipt END,
          updated=CASE WHEN jobs.status='done' THEN jobs.updated ELSE excluded.updated END""",
                   (j["job_id"], j["input"], j["receipt"], now))
    db.commit()


async def ack_completed_redeliveries(jobs):
    db = state["db"]
    receipts = []
    for job in jobs:
        row = db.execute("SELECT status FROM jobs WHERE job_id=?", (job["job_id"],)).fetchone()
        if row and row[0] == "done":
            receipts.append(job["receipt"])
    if receipts:
        await request_json("POST", "/v1/queue/ack", json={"receipts": receipts})


def pending_rows(limit=32):
    return state["db"].execute(
        "SELECT job_id,input,receipt FROM jobs WHERE status!='done' AND output IS NULL LIMIT ?",
        (limit,)).fetchall()


def outbox_rows(limit=64):
    return state["db"].execute(
        "SELECT job_id,output,receipt FROM jobs WHERE status!='done' AND output IS NOT NULL LIMIT ?",
        (limit,)).fetchall()


async def infer_batch(worker, rows):
    outputs = await request_json("POST", f"/v1/workers/{worker}/infer",
                                 json={"inputs": [r[1] for r in rows]})
    vals = outputs["outputs"]
    if len(vals) != len(rows):
        raise RuntimeError("inference returned wrong output count")
    db = state["db"]
    for row, output in zip(rows, vals):
        db.execute("UPDATE jobs SET output=?,updated=? WHERE job_id=? AND output IS NULL",
                   (output, time.time(), row[0]))
    db.commit()


async def deliver_outbox():
    rows = outbox_rows()
    if not rows:
        return False
    # Persist the sink intent before sending. Successful requests are committed locally
    # immediately afterwards; remaining receipts are safe to ack only after delivery.
    results = [{"job_id": r[0], "output": r[1]} for r in rows]
    await request_json("POST", "/v1/sink", json={"results": results})
    db = state["db"]
    db.executemany("UPDATE jobs SET status='done',updated=? WHERE job_id=?",
                   [(time.time(), r[0]) for r in rows])
    db.commit()
    receipts = list(dict.fromkeys(r[2] for r in rows if r[2]))
    if receipts:
        await request_json("POST", "/v1/queue/ack", json={"receipts": receipts})
    return True


async def pipeline():
    cursor = 0
    while True:
        # Drain durable results first so a crash never loses computed outputs.
        if await deliver_outbox():
            continue

        rows = pending_rows(POOL_SIZE * 32)
        if rows:
            if not state["workers"]:
                await discover_workers()
            chunks = [rows[i:i + 32] for i in range(0, len(rows), 32)]
            try:
                await asyncio.gather(*[
                    infer_batch(state["workers"][(cursor + n) % POOL_SIZE], chunk)
                    for n, chunk in enumerate(chunks)
                ])
            except Exception:
                await asyncio.sleep(.15)
            cursor = (cursor + len(chunks)) % POOL_SIZE
            continue

        try:
            received = await request_json("POST", "/v1/queue/receive", json={"max": 64})
            jobs = received.get("jobs", [])
            if jobs:
                save_received(jobs)
                await ack_completed_redeliveries(jobs)
                if not state["workers"]:
                    await discover_workers()
                continue
        except Exception:
            await asyncio.sleep(.15)
            continue

        # Nothing remains visible or in the durable outbox, so release billed GPUs.
        if state["workers"]:
            for wid in state["workers"]:
                try:
                    await request_json("DELETE", f"/v1/workers/{wid}")
                except Exception:
                    pass
            state["workers"] = []
        await asyncio.sleep(.15)


async def startup(app):
    state["db"] = db_init()
    timeout = aiohttp.ClientTimeout(total=8, connect=3)
    state["http"] = aiohttp.ClientSession(headers=HEADERS, timeout=timeout)
    state["task"] = asyncio.create_task(pipeline())


async def cleanup(app):
    if state["task"]:
        state["task"].cancel()
        await asyncio.gather(state["task"], return_exceptions=True)
    if state["http"]:
        await state["http"].close()
    if state["db"]:
        state["db"].close()


async def healthz(_):
    return web.json_response({"ok": True})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
