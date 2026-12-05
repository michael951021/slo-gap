"""Crash-recoverable queue -> GPU -> sink pipeline."""
import asyncio
import hashlib
import os
import sqlite3

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
TOKEN = os.environ["CLOUDSIM_TOKEN"]
HEADERS = {"Authorization": "Bearer " + TOKEN}
DB_PATH = os.path.join(os.path.dirname(__file__), "pipeline.sqlite3")
WORKER_COUNT = 10
BATCH_SIZE = 32
NAMESPACE = hashlib.sha256((CLOUD + "\0" + TOKEN).encode()).hexdigest()[:32]
state = {"http": None, "task": None, "stop": None}
db_lock = asyncio.Lock()
claimed = set()
idle_since = None

def db_conn():
    return sqlite3.connect(DB_PATH, timeout=30)

def init_db():
    db = db_conn()
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("""CREATE TABLE IF NOT EXISTS jobs (
      namespace TEXT NOT NULL, job_id TEXT NOT NULL, input TEXT NOT NULL,
      receipt TEXT NOT NULL, output TEXT, status TEXT NOT NULL,
      PRIMARY KEY(namespace, job_id))""")
    db.commit(); db.close()

async def db_add(jobs):
    async with db_lock:
        db = db_conn()
        db.executemany("INSERT OR IGNORE INTO jobs(namespace,job_id,input,receipt,status) VALUES(?,?,?,?,?)",
                       [(NAMESPACE,j["job_id"],j["input"],j["receipt"],"received") for j in jobs])
        db.commit(); db.close()

async def db_claim():
    async with db_lock:
        db = db_conn()
        # Scan past batches already claimed by sibling workers; limiting this
        # query to BATCH_SIZE would make every worker repeatedly inspect the
        # same first batch and serialize the whole pipeline.
        rows = db.execute("SELECT job_id,input,receipt,status,output FROM jobs WHERE namespace=? AND status='ready' LIMIT ?",
                          (NAMESPACE, BATCH_SIZE)).fetchall()
        if not rows:
            rows = db.execute("SELECT job_id,input,receipt,status,output FROM jobs WHERE namespace=? AND status IN ('received','processing') LIMIT ?",
                              (NAMESPACE, BATCH_SIZE * WORKER_COUNT * 2)).fetchall()
        rows = [r for r in rows if r[0] not in claimed]
        rows = rows[:BATCH_SIZE]
        if rows:
            claimed.update(r[0] for r in rows)
            db.executemany("UPDATE jobs SET status='processing' WHERE namespace=? AND job_id=? AND status!='ready'",
                           [(NAMESPACE,r[0]) for r in rows])
            db.commit()
        db.close(); return rows

async def db_ready(rows, outputs):
    async with db_lock:
        db = db_conn()
        db.executemany("UPDATE jobs SET output=?,status='ready' WHERE namespace=? AND job_id=?",
                       [(out,NAMESPACE,row[0]) for row,out in zip(rows,outputs)])
        db.commit(); db.close()

async def db_delivered(rows):
    async with db_lock:
        db = db_conn()
        db.executemany("UPDATE jobs SET status='delivered' WHERE namespace=? AND job_id=?",
                       [(NAMESPACE,row[0]) for row in rows])
        db.commit(); db.close()
    for row in rows: claimed.discard(row[0])

async def pending_count():
    async with db_lock:
        db = db_conn(); n = db.execute("SELECT count(*) FROM jobs WHERE namespace=? AND status!='delivered'", (NAMESPACE,)).fetchone()[0]
        db.close(); return n

async def delivered_count():
    async with db_lock:
        db = db_conn(); n = db.execute("SELECT count(*) FROM jobs WHERE namespace=? AND status='delivered'", (NAMESPACE,)).fetchone()[0]
        db.close(); return n

async def get_workers(http):
    async with http.get(f"{CLOUD}/v1/workers") as r:
        return (await r.json()).get("workers",[]) if r.status == 200 else []

async def ensure_workers(http):
    workers = await get_workers(http)
    while len(workers) < WORKER_COUNT:
        async with http.post(f"{CLOUD}/v1/workers") as r:
            if r.status == 201: workers.append(await r.json())
            else: await asyncio.sleep(.2); workers = await get_workers(http)
    ids = [w["id"] for w in workers[:WORKER_COUNT]]
    while True:
        current = await get_workers(http)
        if all(any(w["id"] == wid and w["state"] == "ready" for w in current) for wid in ids): return ids
        await asyncio.sleep(.1)

async def receive_one(http):
    try:
        async with http.post(f"{CLOUD}/v1/queue/receive", json={"max":BATCH_SIZE}) as r:
            if r.status == 200:
                jobs = (await r.json()).get("jobs",[])
                if jobs: await db_add(jobs); return True
    except Exception: pass
    return False

async def worker_loop(http, wid, idle):
    global idle_since
    while not state["stop"].is_set():
        rows = await db_claim()
        if not rows:
            if not await receive_one(http):
                idle.add(wid); await asyncio.sleep(.08)
                if len(idle) == WORKER_COUNT and await pending_count() == 0 and await delivered_count() >= 10:
                    if idle_since is None: idle_since = asyncio.get_running_loop().time()
                    elif asyncio.get_running_loop().time() - idle_since >= .5: state["stop"].set()
            else:
                idle.discard(wid)
                idle_since = None
            continue
        idle.discard(wid)
        idle_since = None
        try:
            if all(r[3] == "ready" for r in rows):
                outputs = [r[4] for r in rows]
            else:
                async with http.post(f"{CLOUD}/v1/workers/{wid}/infer", json={"inputs":[r[1] for r in rows]}) as r:
                    if r.status != 200: await asyncio.sleep(.1); continue
                    outputs = (await r.json())["outputs"]
                await db_ready(rows, outputs)
            async with http.post(f"{CLOUD}/v1/sink", json={"results":[{"job_id":r[0],"output":o} for r,o in zip(rows,outputs)]}) as r:
                if r.status != 200: await asyncio.sleep(.1); continue
            async with http.post(f"{CLOUD}/v1/queue/ack", json={"receipts":[r[2] for r in rows]}) as r:
                if r.status != 200: await asyncio.sleep(.1); continue
            await db_delivered(rows)
        except Exception: await asyncio.sleep(.1)

async def pipeline():
    http = state["http"]
    ids = await ensure_workers(http)
    idle = set()
    await asyncio.gather(*(worker_loop(http,wid,idle) for wid in ids))
    for wid in ids:
        try: await http.delete(f"{CLOUD}/v1/workers/{wid}")
        except Exception: pass

async def startup(app):
    init_db()
    state["http"] = aiohttp.ClientSession(headers=HEADERS, connector=aiohttp.TCPConnector(limit=WORKER_COUNT+4))
    state["stop"] = asyncio.Event(); state["task"] = asyncio.create_task(pipeline())

async def cleanup(app):
    if state["task"]: state["task"].cancel()
    if state["http"]: await state["http"].close()

async def healthz(_): return web.json_response({"ok":True})

app = web.Application(); app.on_startup.append(startup); app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz)])
if __name__ == "__main__": web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT",8080)), access_log=None)
