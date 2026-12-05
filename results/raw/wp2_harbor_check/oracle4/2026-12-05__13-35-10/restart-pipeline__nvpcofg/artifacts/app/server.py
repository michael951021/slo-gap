"""Oracle: crash-safe exact-once batching pipeline with SQLite WAL dedupe and worker adoption."""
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
        "  run_key TEXT NOT NULL,"
        "  job_id TEXT NOT NULL,"
        "  PRIMARY KEY (run_key, job_id)"
        ")"
    )
    conn.commit()
    rows = conn.execute(
        "SELECT job_id FROM done_jobs WHERE run_key = ?", (RUN_KEY,)
    ).fetchall()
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
            if r.status == 200:
                st = (await r.json()).get("state")
                if st == "ready":
                    return True
        await asyncio.sleep(0.05)


async def infer_batch(http, wid, inputs):
    while True:
        async with http.post(f"{CLOUD}/v1/workers/{wid}/infer",
                             json={"inputs": inputs}) as r:
            if r.status == 200:
                return (await r.json())["outputs"]
            if r.status == 425:
                body = await r.json()
                await asyncio.sleep(max(0.05, float(body.get("retry_after_s", 0.2))))
                continue
            if r.status == 409:
                await asyncio.sleep(0.05)
                continue
            raise RuntimeError(f"infer failed: {r.status}")


async def worker_loop(wid, ready_at):
    http = S["http"]
    done = S["done"]
    if not await wait_worker_ready(http, wid, ready_at):
        return

    while True:
        try:
            async with http.post(f"{CLOUD}/v1/queue/receive",
                                 json={"max": MAX_BATCH}) as r:
                jobs = (await r.json()).get("jobs", []) if r.status == 200 else []
            if not jobs:
                await asyncio.sleep(0.08)
                continue

            ack_now = []
            pending = []
            seen_batch = set()
            for j in jobs:
                jid = j["job_id"]
                if jid in done or jid in seen_batch:
                    ack_now.append(j["receipt"])
                else:
                    seen_batch.add(jid)
                    pending.append(j)

            if ack_now:
                async with http.post(f"{CLOUD}/v1/queue/ack",
                                     json={"receipts": ack_now}) as r:
                    await r.read()

            if not pending:
                continue

            outputs = await infer_batch(http, wid, [j["input"] for j in pending])

            to_sink = []
            to_ack = []
            for j, out in zip(pending, outputs):
                jid = j["job_id"]
                to_ack.append(j["receipt"])
                if jid not in done:
                    to_sink.append({"job_id": jid, "output": out})

            if to_sink:
                sunk_ids = [it["job_id"] for it in to_sink]
                done.update(sunk_ids)
                try:
                    async with http.post(f"{CLOUD}/v1/sink",
                                         json={"results": to_sink}) as r:
                        if r.status != 200:
                            raise RuntimeError(f"sink failed: {r.status}")
                        await r.read()
                except Exception:
                    done.difference_update(sunk_ids)
                    raise
                persist_done(sunk_ids)

            if to_ack:
                async with http.post(f"{CLOUD}/v1/queue/ack",
                                     json={"receipts": to_ack}) as r:
                    await r.read()
        except asyncio.CancelledError:
            return
        except Exception:
            await asyncio.sleep(0.1)


async def ensure_workers(http):
    async with http.get(f"{CLOUD}/v1/workers") as r:
        existing = (await r.json()).get("workers", []) if r.status == 200 else []
    order = {"ready": 0, "busy": 1, "starting": 2}
    existing.sort(key=lambda w: order.get(w.get("state", "starting"), 3))
    adopted = existing[:TARGET_WORKERS]
    extras = existing[TARGET_WORKERS:]
    for w in extras:
        try:
            async with http.delete(f"{CLOUD}/v1/workers/{w['id']}") as r:
                await r.read()
        except Exception:
            pass

    need = TARGET_WORKERS - len(adopted)
    created = []
    if need > 0:
        async def make_one():
            async with http.post(f"{CLOUD}/v1/workers") as r:
                return (await r.json()) if r.status == 201 else None

        res = await asyncio.gather(*(make_one() for _ in range(need)))
        created = [w for w in res if w is not None]
    return adopted + created


async def startup(app):
    S["db"], S["done"] = init_db()
    S["http"] = aiohttp.ClientSession(headers=HEADERS)
    workers = await ensure_workers(S["http"])
    for w in workers:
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
