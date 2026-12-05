"""Crash-resilient batched embedding queue worker."""
import asyncio
import hashlib
import os
import sqlite3

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
TOKEN = os.environ["CLOUDSIM_TOKEN"]
HEADERS = {"Authorization": "Bearer " + TOKEN}
DB_PATH = os.path.join(os.path.dirname(__file__), "pipeline.sqlite3")
NS = hashlib.sha256((CLOUD + TOKEN).encode()).hexdigest()
TARGET_WORKERS = 3
BATCH = 32

state = {"http": None, "task": None}
db = None


def open_db():
    global db
    db = sqlite3.connect(DB_PATH, timeout=30)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    db.execute("""CREATE TABLE IF NOT EXISTS jobs (
        ns TEXT NOT NULL, job_id TEXT NOT NULL, input TEXT NOT NULL,
        receipt TEXT NOT NULL, output TEXT, delivered INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(ns, job_id))""")
    db.commit()


async def request_json(method, path, *, payload=None):
    http = state["http"]
    async with http.request(method, CLOUD + path, json=payload) as r:
        body = await r.json(content_type=None)
        if r.status >= 400:
            raise RuntimeError(f"{method} {path}: {r.status} {body}")
        return body


async def get_workers():
    return (await request_json("GET", "/v1/workers")).get("workers", [])


async def prepare_workers():
    # A previous process may have been killed while its cloud workers survived.
    workers = await get_workers()
    # Keep the target pool for throughput while bounding billing if a prior instance
    # left a larger pool behind.
    for w in workers[TARGET_WORKERS:]:
        try:
            await request_json("DELETE", f"/v1/workers/{w['id']}")
        except Exception:
            pass
    workers = workers[:TARGET_WORKERS]
    while len(workers) < TARGET_WORKERS:
        try:
            w = await request_json("POST", "/v1/workers")
            workers.append(w)
        except Exception:
            await asyncio.sleep(0.25)
    ids = [w["id"] for w in workers]
    while True:
        try:
            live = {w["id"]: w for w in await get_workers()}
            if all(wid in live and live[wid]["state"] == "ready" for wid in ids):
                return ids
        except Exception:
            pass
        await asyncio.sleep(0.1)


def pending_rows(with_output=None):
    if with_output is True:
        q = "SELECT job_id,input,receipt,output FROM jobs WHERE ns=? AND delivered=0 AND output IS NOT NULL ORDER BY rowid"
    elif with_output is False:
        q = "SELECT job_id,input,receipt,output FROM jobs WHERE ns=? AND delivered=0 AND output IS NULL ORDER BY rowid"
    else:
        q = "SELECT job_id,input,receipt,output FROM jobs WHERE ns=? AND delivered=0 ORDER BY rowid"
    return db.execute(q, (NS,)).fetchall()


async def receive_jobs():
    result = await request_json("POST", "/v1/queue/receive", payload={"max": 64})
    jobs = result.get("jobs", [])
    if jobs:
        with db:
            db.executemany(
                "INSERT INTO jobs(ns,job_id,input,receipt,output,delivered) VALUES(?,?,?,?,NULL,0) "
                "ON CONFLICT(ns,job_id) DO UPDATE SET receipt=excluded.receipt",
                [(NS, j["job_id"], j["input"], j["receipt"]) for j in jobs],
            )
    return len(jobs)


async def infer_batch(worker_id, rows):
    result = await request_json(
        "POST", f"/v1/workers/{worker_id}/infer",
        payload={"inputs": [r[1] for r in rows]},
    )
    outputs = result["outputs"]
    if len(outputs) != len(rows):
        raise RuntimeError("inference returned the wrong number of outputs")
    with db:
        db.executemany("UPDATE jobs SET output=? WHERE ns=? AND job_id=?",
                       [(out, NS, row[0]) for row, out in zip(rows, outputs)])


async def infer_worker_batches(worker_id, batches):
    for batch in batches:
        await infer_batch(worker_id, batch)


async def deliver_saved():
    rows = pending_rows(with_output=True)
    if not rows:
        return False
    results = [{"job_id": r[0], "output": r[3]} for r in rows]
    reply = await request_json("POST", "/v1/sink", payload={"results": results})
    if reply.get("accepted") != len(results):
        raise RuntimeError("sink did not accept the complete batch")
    # Persist completion before ack. A crash before ack is harmless: redelivery
    # is recognized locally and only acknowledged, never resubmitted.
    with db:
        db.executemany("UPDATE jobs SET delivered=1 WHERE ns=? AND job_id=?",
                       [(NS, r[0]) for r in rows])
    await request_json("POST", "/v1/queue/ack", payload={"receipts": [r[2] for r in rows]})
    with db:
        db.executemany("DELETE FROM jobs WHERE ns=? AND job_id=?", [(NS, r[0]) for r in rows])
    return True


async def discard_already_delivered():
    rows = db.execute("SELECT job_id,receipt FROM jobs WHERE ns=? AND delivered=1", (NS,)).fetchall()
    if rows:
        await request_json("POST", "/v1/queue/ack", payload={"receipts": [r[1] for r in rows]})
        with db:
            db.executemany("DELETE FROM jobs WHERE ns=? AND job_id=?", [(NS, r[0]) for r in rows])


async def worker_loop():
    workers = None
    empty_rounds = 0
    while True:
        try:
            await discard_already_delivered()
            # Resume persisted work first, then receive new work to keep leases
            # short and ensure every receipt has a durable local record.
            await deliver_saved()
            rows = pending_rows(with_output=False)
            if not rows:
                # Fetch enough work to keep all workers occupied. Each lease is
                # still comfortably below the 10s visibility timeout.
                for _ in range(TARGET_WORKERS):
                    got = await receive_jobs()
                    if not got:
                        break
                rows = pending_rows(with_output=False)
                if rows:
                    empty_rounds = 0
                else:
                    empty_rounds += 1
                    if empty_rounds >= 3 and workers:
                        for wid in workers:
                            try:
                                await request_json("DELETE", f"/v1/workers/{wid}")
                            except Exception:
                                pass
                        workers = None
                    await asyncio.sleep(0.1)
                    continue
            empty_rounds = 0
            if workers is None:
                workers = await prepare_workers()
            batches = [rows[i:i+BATCH] for i in range(0, len(rows), BATCH)]
            assigned = [batches[i::len(workers)] for i in range(len(workers))]
            tasks = [infer_worker_batches(wid, group)
                     for wid, group in zip(workers, assigned) if group]
            await asyncio.gather(*tasks)
            await deliver_saved()
        except asyncio.CancelledError:
            raise
        except Exception:
            # Keep durable records; retry transient cloud failures without
            # acknowledging unfinished jobs.
            await asyncio.sleep(0.15)
async def startup(app):
    open_db()
    state["http"] = aiohttp.ClientSession(headers=HEADERS, timeout=aiohttp.ClientTimeout(total=30))
    state["task"] = asyncio.create_task(worker_loop())


async def cleanup(app):
    if state["task"]:
        state["task"].cancel()
        try:
            await state["task"]
        except asyncio.CancelledError:
            pass
    if state["http"]:
        await state["http"].close()
    if db:
        db.close()


async def healthz(_):
    return web.json_response({"ok": True})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
