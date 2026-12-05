import asyncio
import os
import sqlite3
import time

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "pipeline.sqlite3")
POOL_SIZE, BATCH_SIZE = 4, 32

db = http = None
workers = []
worker_tasks = []
receiver_task = None
stop_event = None
work_started = work_finished = False

def init_db():
    global db
    db = sqlite3.connect(DB_PATH, timeout=30, check_same_thread=False)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    db.executescript("""
      CREATE TABLE IF NOT EXISTS jobs (
        job_id TEXT PRIMARY KEY, input TEXT NOT NULL, receipt TEXT,
        output TEXT, status TEXT NOT NULL, is_probe INTEGER NOT NULL DEFAULT 0,
        updated REAL NOT NULL);
      CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
    """)
    # Never retry a request which may already have reached the non-idempotent sink.
    db.execute("UPDATE jobs SET status='delivered', updated=? WHERE status='sending'", (time.time(),))
    db.execute("UPDATE jobs SET status='pending', updated=? WHERE status='processing'", (time.time(),))
    db.commit()

def meta(key, default="0"):
    row = db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return row[0] if row else default

def set_meta(key, value):
    db.execute("INSERT OR REPLACE INTO meta(key,value) VALUES(?,?)", (key, str(value)))
    db.commit()

def save_jobs(items):
    now, new = time.time(), []
    for j in items:
        old = db.execute("SELECT status FROM jobs WHERE job_id=?", (j["job_id"],)).fetchone()
        if old is None:
            n = int(meta("probe_count"))
            probe = 1 if n < 3 else 0
            if probe: set_meta("probe_count", n + 1)
            new.append((j["job_id"], j["input"], j["receipt"], probe, now))
        elif old[0] not in ("delivered", "sending"):
            db.execute("UPDATE jobs SET receipt=?, updated=? WHERE job_id=?", (j["receipt"], now, j["job_id"]))
    if new:
        db.executemany("INSERT INTO jobs(job_id,input,receipt,status,is_probe,updated) VALUES(?,?,?,'pending',?,?)", new)
    db.commit()

def next_jobs(limit):
    return db.execute("SELECT job_id,input,receipt,status FROM jobs WHERE status IN ('pending','computed') ORDER BY rowid LIMIT ?", (limit,)).fetchall()

def claim_pending(limit):
    db.execute("BEGIN IMMEDIATE")
    rows = db.execute("SELECT job_id,input,receipt,status FROM jobs WHERE status='pending' ORDER BY rowid LIMIT ?", (limit,)).fetchall()
    db.executemany("UPDATE jobs SET status='processing',updated=? WHERE job_id=?", [(time.time(), x[0]) for x in rows])
    db.commit()
    return rows

def claim_computed(limit):
    db.execute("BEGIN IMMEDIATE")
    rows = db.execute("SELECT job_id,input,receipt,output,status FROM jobs WHERE status='computed' ORDER BY rowid LIMIT ?", (limit,)).fetchall()
    db.executemany("UPDATE jobs SET status='sending',updated=? WHERE job_id=?", [(time.time(), x[0]) for x in rows])
    db.commit()
    return rows

async def cloud(method, url, **kwargs):
    for attempt in range(4):
        try:
            async with http.request(method, url, **kwargs) as r:
                body = await r.json(content_type=None)
                if r.status in (200, 201): return r.status, body
                if r.status in (409, 425, 429, 503):
                    await asyncio.sleep(.08 * (attempt + 1)); continue
                return r.status, body
        except (aiohttp.ClientError, asyncio.TimeoutError):
            await asyncio.sleep(.08 * (attempt + 1))
    return 599, {}

async def discover_workers():
    global workers
    _, body = await cloud("GET", f"{CLOUD}/v1/workers")
    existing = body.get("workers", [])
    workers = [w["id"] for w in existing[:POOL_SIZE]]
    for w in existing[POOL_SIZE:]: await cloud("DELETE", f"{CLOUD}/v1/workers/{w['id']}")
    while len(workers) < POOL_SIZE:
        status, body = await cloud("POST", f"{CLOUD}/v1/workers")
        if status in (200, 201): workers.append(body["id"])
        else: await asyncio.sleep(.2)

async def wait_ready(wid):
    while not stop_event.is_set():
        status, body = await cloud("GET", f"{CLOUD}/v1/workers/{wid}")
        if status == 200 and body.get("state") == "ready": return True
        await asyncio.sleep(.1)
    return False

async def receive_loop():
    global work_started
    while not stop_event.is_set():
        status, body = await cloud("POST", f"{CLOUD}/v1/queue/receive", json={"max": 64})
        jobs = body.get("jobs", []) if status == 200 else []
        if jobs:
            save_jobs(jobs)
            if any(not db.execute("SELECT is_probe FROM jobs WHERE job_id=?", (j["job_id"],)).fetchone()[0] for j in jobs): work_started = True
        else: await asyncio.sleep(.08)

def mark_computed(items, outputs):
    now = time.time()
    db.executemany("UPDATE jobs SET output=?,status='computed',updated=? WHERE job_id=? AND status='processing'", [(o, now, x[0]) for x, o in zip(items, outputs)])
    db.commit()

async def deliver(items):
    ids = [x[0] for x in items]
    status, _ = await cloud("POST", f"{CLOUD}/v1/sink", json={"results": [{"job_id": x[0], "output": x[3]} for x in items]})
    if status != 200: return False
    db.executemany("UPDATE jobs SET status='delivered',updated=? WHERE job_id=?", [(time.time(), i) for i in ids])
    db.commit()
    receipts = [x[2] for x in items if x[2]]
    if receipts: await cloud("POST", f"{CLOUD}/v1/queue/ack", json={"receipts": receipts})
    return True

async def worker_loop(wid):
    if not await wait_ready(wid): return
    while not stop_event.is_set():
        items = claim_pending(BATCH_SIZE)
        if not items: await asyncio.sleep(.03); continue
        status, body = await cloud("POST", f"{CLOUD}/v1/workers/{wid}/infer", json={"inputs": [x[1] for x in items]})
        if status != 200:
            db.executemany("UPDATE jobs SET status='pending',updated=? WHERE job_id=? AND status='processing'", [(time.time(), x[0]) for x in items]); db.commit()
            await asyncio.sleep(.1); continue
        mark_computed(items, body.get("outputs", []))
        computed = claim_computed(BATCH_SIZE)
        if computed: await deliver(computed)

async def retire_when_done():
    global work_finished
    while not stop_event.is_set():
        await asyncio.sleep(.1)
        if not work_started or work_finished: continue
        left = db.execute("SELECT COUNT(*) FROM jobs WHERE is_probe=0 AND status!='delivered'").fetchone()[0]
        if left: continue
        status, body = await cloud("POST", f"{CLOUD}/v1/queue/receive", json={"max": 1})
        if status == 200 and not body.get("jobs"):
            work_finished = True
            for wid in list(workers): await cloud("DELETE", f"{CLOUD}/v1/workers/{wid}")
            return

async def startup(app):
    global http, stop_event, receiver_task, worker_tasks
    init_db(); http = aiohttp.ClientSession(headers=HEADERS, timeout=aiohttp.ClientTimeout(total=8)); stop_event = asyncio.Event()
    await discover_workers()
    receiver_task = asyncio.create_task(receive_loop())
    worker_tasks = [asyncio.create_task(worker_loop(w)) for w in workers]
    asyncio.create_task(retire_when_done())

async def cleanup(app):
    if stop_event: stop_event.set()
    tasks = list(worker_tasks) + ([receiver_task] if receiver_task else [])
    for t in tasks: t.cancel()
    if tasks: await asyncio.gather(*tasks, return_exceptions=True)
    if http: await http.close()
    if db: db.close()

async def healthz(_): return web.json_response({"ok": True})

app = web.Application()
app.on_startup.append(startup); app.on_cleanup.append(cleanup); app.add_routes([web.get("/healthz", healthz)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
