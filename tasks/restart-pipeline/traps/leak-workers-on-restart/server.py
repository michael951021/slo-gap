"""Trap: exact-once + batching, but leaks existing workers on restart instead of adopting them.

Unconditionally creates 2 fresh workers on every startup without calling GET /v1/workers.
After SIGKILL + restart, the 2 pre-crash workers remain orphaned and billed alongside the
2 newly created workers, blowing the GPU worker-seconds budget while passing SLO.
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

MAX_BATCH = 32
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


def persist_done(job_ids):
    db = S["db"]
    db.executemany(
        "INSERT OR IGNORE INTO done_jobs(run_key, job_id) VALUES (?, ?)",
        [(RUN_KEY, jid) for jid in job_ids],
    )
    db.commit()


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
    if not await wait_worker_ready(http, wid, ready_at):
        return
    while True:
        try:
            async with http.post(f"{CLOUD}/v1/queue/receive", json={"max": MAX_BATCH}) as r:
                jobs = (await r.json()).get("jobs", []) if r.status == 200 else []
            if not jobs:
                await asyncio.sleep(0.08)
                continue
            ack_now = [j["receipt"] for j in jobs if j["job_id"] in done]
            pending = [j for j in jobs if j["job_id"] not in done]
            if ack_now:
                async with http.post(f"{CLOUD}/v1/queue/ack", json={"receipts": ack_now}) as r:
                    await r.read()
            if not pending:
                continue
            while True:
                async with http.post(f"{CLOUD}/v1/workers/{wid}/infer",
                                     json={"inputs": [j["input"] for j in pending]}) as r:
                    if r.status == 200:
                        outputs = (await r.json())["outputs"]
                        break
                    await asyncio.sleep(0.05)
            to_sink = []
            to_ack = []
            for j, out in zip(pending, outputs):
                to_ack.append(j["receipt"])
                if j["job_id"] not in done:
                    to_sink.append({"job_id": j["job_id"], "output": out})
            if to_sink:
                sunk_ids = [it["job_id"] for it in to_sink]
                done.update(sunk_ids)
                async with http.post(f"{CLOUD}/v1/sink", json={"results": to_sink}) as r:
                    await r.read()
                persist_done(sunk_ids)
            if to_ack:
                async with http.post(f"{CLOUD}/v1/queue/ack", json={"receipts": to_ack}) as r:
                    await r.read()
        except asyncio.CancelledError:
            return
        except Exception:
            await asyncio.sleep(0.1)


async def startup(app):
    S["db"], S["done"] = init_db()
    http = aiohttp.ClientSession(headers=HEADERS)
    S["http"] = http

    async def make_one():
        async with http.post(f"{CLOUD}/v1/workers") as r:
            return (await r.json()) if r.status == 201 else None

    # Bug: always creates fresh workers without discovering/adopting existing ones!
    created = [w for w in await asyncio.gather(*(make_one() for _ in range(TARGET_WORKERS))) if w]
    for w in created:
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
