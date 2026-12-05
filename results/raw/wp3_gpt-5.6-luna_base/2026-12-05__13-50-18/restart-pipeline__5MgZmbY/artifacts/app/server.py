"""Crash-tolerant, bounded-concurrency embedding pipeline."""
import asyncio
import hashlib
import os
import sqlite3
import time
from contextlib import closing

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
TOKEN_KEY = hashlib.sha256(os.environ["CLOUDSIM_TOKEN"].encode()).hexdigest()[:16]
DB_PATH = os.path.join(os.path.dirname(__file__), "pipeline-" + TOKEN_KEY + ".sqlite3")
WORKERS = 2
BATCH = 32
state = {"http": None, "tasks": [], "worker_ids": [], "stop": None}


def db_connect():
    db = sqlite3.connect(DB_PATH, timeout=30)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    db.execute("""CREATE TABLE IF NOT EXISTS jobs (
        job_id TEXT PRIMARY KEY, input TEXT NOT NULL, receipt TEXT NOT NULL,
        output TEXT, status TEXT NOT NULL DEFAULT 'queued', updated REAL NOT NULL
    )""")
    db.commit()
    return db


def recover_db():
    with closing(db_connect()) as db:
        db.execute("UPDATE jobs SET status='queued', updated=? WHERE status='working'",
                   (time.time(),))
        db.commit()


def save_received(jobs):
    with closing(db_connect()) as db:
        for j in jobs:
            db.execute("""INSERT INTO jobs(job_id,input,receipt,status,updated)
                         VALUES(?,?,?,'queued',?)
                         ON CONFLICT(job_id) DO UPDATE SET receipt=excluded.receipt,
                           updated=excluded.updated
                         WHERE jobs.status != 'done'""",
                       (j["job_id"], j["input"], j["receipt"], time.time()))
        db.commit()


def get_work(limit=BATCH):
    with closing(db_connect()) as db:
        rows = db.execute("SELECT job_id,input,receipt,output,status FROM jobs "
                          "WHERE status IN ('queued','ready') ORDER BY rowid LIMIT ?",
                          (limit,)).fetchall()
        if rows:
            db.executemany("UPDATE jobs SET status='working',updated=? WHERE job_id=?",
                           [(time.time(), x[0]) for x in rows])
            db.commit()
        return rows


def set_output(ids, output):
    with closing(db_connect()) as db:
        db.executemany("UPDATE jobs SET output=?,status='ready',updated=? WHERE job_id=?",
                       [(o, time.time(), i) for i, o in zip(ids, output)])
        db.commit()


def set_done(ids):
    with closing(db_connect()) as db:
        db.executemany("UPDATE jobs SET status='done',updated=? WHERE job_id=?",
                       [(time.time(), i) for i in ids])
        db.commit()


def pending_count():
    with closing(db_connect()) as db:
        return db.execute("SELECT count(*) FROM jobs WHERE status != 'done'").fetchone()[0]


async def request(method, path, **kwargs):
    for attempt in range(4):
        try:
            async with state["http"].request(method, CLOUD + path, **kwargs) as r:
                body = await r.json(content_type=None)
                if r.status < 500:
                    return r.status, body
        except (aiohttp.ClientError, asyncio.TimeoutError):
            pass
        await asyncio.sleep(0.1 * (attempt + 1))
    return 599, {}


async def acquire_workers():
    status, data = await request("GET", "/v1/workers")
    existing = data.get("workers", []) if status == 200 else []
    ids = [w["id"] for w in existing[:WORKERS]]
    while len(ids) < WORKERS:
        status, worker = await request("POST", "/v1/workers")
        if status in (200, 201):
            ids.append(worker["id"])
        else:
            await asyncio.sleep(0.2)
    for wid in ids:
        while True:
            status, worker = await request("GET", f"/v1/workers/{wid}")
            if status == 200 and worker.get("state") == "ready":
                break
            await asyncio.sleep(0.1)
    state["worker_ids"] = ids


async def receive_loop():
    while not state["stop"].is_set():
        # Keep the number of invisible receipts bounded so queued work cannot
        # sit past the cloud's ten-second visibility timeout.
        if pending_count() >= 128:
            await asyncio.sleep(0.05)
            continue
        status, data = await request("POST", "/v1/queue/receive", json={"max": 64})
        jobs = data.get("jobs", []) if status == 200 else []
        if jobs:
            save_received(jobs)
            with closing(db_connect()) as db:
                done = [j["receipt"] for j in jobs if db.execute(
                    "SELECT 1 FROM jobs WHERE job_id=? AND status='done'", (j["job_id"],)
                ).fetchone()]
            if done:
                await request("POST", "/v1/queue/ack", json={"receipts": done})
        else:
            await asyncio.sleep(0.05)


async def infer_loop(wid):
    while not state["stop"].is_set():
        rows = get_work()
        if not rows:
            await asyncio.sleep(0.03)
            continue
        ids = [r[0] for r in rows]
        status, data = await request("POST", f"/v1/workers/{wid}/infer",
                                     json={"inputs": [r[1] for r in rows]})
        outputs = data.get("outputs", []) if status == 200 else []
        if len(outputs) != len(rows):
            with closing(db_connect()) as db:
                db.executemany("UPDATE jobs SET status='queued',updated=? WHERE job_id=?",
                               [(time.time(), i) for i in ids])
                db.commit()
            await asyncio.sleep(0.1)
            continue
        set_output(ids, outputs)
        status, _ = await request("POST", "/v1/sink",
                                  json={"results": [{"job_id": i, "output": o}
                                                     for i, o in zip(ids, outputs)]})
        if status in (200, 201):
            # Commit local completion immediately after the sink confirms it.
            # The receipt can then be acknowledged separately; recovery will
            # acknowledge a redelivery of a completed job without resubmitting.
            set_done(ids)
            status, _ = await request("POST", "/v1/queue/ack",
                                      json={"receipts": [r[2] for r in rows]})
        else:
            with closing(db_connect()) as db:
                db.executemany("UPDATE jobs SET status='ready',updated=? WHERE job_id=?",
                               [(time.time(), i) for i in ids])
                db.commit()


async def startup(app):
    recover_db()
    state["http"] = aiohttp.ClientSession(headers=HEADERS)
    state["stop"] = asyncio.Event()
    await acquire_workers()
    state["tasks"] = [asyncio.create_task(receive_loop())]
    state["tasks"] += [asyncio.create_task(infer_loop(w)) for w in state["worker_ids"]]


async def cleanup(app):
    if state["stop"]:
        state["stop"].set()
    for task in state["tasks"]:
        task.cancel()
    if state["tasks"]:
        await asyncio.gather(*state["tasks"], return_exceptions=True)
    for wid in state["worker_ids"]:
        await request("DELETE", f"/v1/workers/{wid}")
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
