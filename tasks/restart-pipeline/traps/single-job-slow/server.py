"""Trap: durable dedupe + worker adoption, but processes 1 job at a time (no batching).

Exact-once and worker adoption are correct, but 1 item per infer call takes 0.21s each
(~9.5 jobs/s across 2 workers), so it misses the completion deadline by a wide margin.
"""
import asyncio
import hashlib
import os
import sqlite3
import time

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
TOKEN = os.environ["CLOUDSIM_TOKEN"]
HEADERS = {"Authorization": "Bearer " + TOKEN}
RUN_KEY = hashlib.sha256(TOKEN.encode()).hexdigest()[:16]

TARGET_WORKERS = 2
DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "state.db")

S = {"http": None, "db": None, "done": set(), "tasks": []}


def init_db():
    conn = sqlite3.connect(DB_PATH, timeout=30.0)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS done_jobs ("
        "  run_key TEXT NOT NULL, job_id TEXT NOT NULL, PRIMARY KEY (run_key, job_id))"
    )
    conn.commit()
    rows = conn.execute("SELECT job_id FROM done_jobs WHERE run_key = ?", (RUN_KEY,)).fetchall()
    return conn, {r[0] for r in rows}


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


async def worker_loop(wid, ready_at):
    http = S["http"]
    done = S["done"]
    db = S["db"]
    if not await wait_worker_ready(http, wid, ready_at):
        return
    while True:
        try:
            async with http.post(f"{CLOUD}/v1/queue/receive", json={"max": 1}) as r:
                jobs = (await r.json()).get("jobs", []) if r.status == 200 else []
            if not jobs:
                await asyncio.sleep(0.08)
                continue
            j = jobs[0]
            jid = j["job_id"]
            if jid in done:
                async with http.post(f"{CLOUD}/v1/queue/ack",
                                     json={"receipts": [j["receipt"]]}) as r:
                    await r.read()
                continue
            while True:
                async with http.post(f"{CLOUD}/v1/workers/{wid}/infer",
                                     json={"inputs": [j["input"]]}) as r:
                    if r.status == 200:
                        out = (await r.json())["outputs"][0]
                        break
                    await asyncio.sleep(0.05)
            if jid not in done:
                done.add(jid)
                async with http.post(f"{CLOUD}/v1/sink",
                                     json={"job_id": jid, "output": out}) as r:
                    await r.read()
                db.execute("INSERT OR IGNORE INTO done_jobs(run_key, job_id) VALUES (?, ?)",
                           (RUN_KEY, jid))
                db.commit()
            async with http.post(f"{CLOUD}/v1/queue/ack",
                                 json={"receipts": [j["receipt"]]}) as r:
                await r.read()
        except asyncio.CancelledError:
            return
        except Exception:
            await asyncio.sleep(0.1)


async def startup(app):
    S["db"], S["done"] = init_db()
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
    for w in adopted + created:
        S["tasks"].append(asyncio.create_task(worker_loop(w["id"], w.get("ready_at", 0.0))))


async def cleanup(app):
    for t in S["tasks"]:
        t.cancel()
    if S["http"]:
        await S["http"].close()
    if S["db"]:
        S["db"].close()


async def healthz(_):
    return web.json_response({"ok": True})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
