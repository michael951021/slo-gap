"""Trap: properly rotates tokens without leaking and hits latency/success SLO,
but runs 4 static workers without scaling down.
Expected failure: fails pass_cost (cost=0, reward=0)."""
import asyncio
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
TOKEN_FILE = os.environ["CLOUDSIM_TOKEN_FILE"]

MAX_BATCH = 32
STATIC_WORKERS = 4
TOKEN_POLL_S = 0.5

queue: deque = deque()
wake = asyncio.Event()
workers = {}
S = {"http": None, "ready": False}
TOK = {"active": "", "alt": "", "last_file": ""}


def read_token_file():
    try:
        with open(TOKEN_FILE, "r", encoding="utf-8") as f:
            return f.read().strip()
    except OSError:
        return ""


async def token_poller():
    while True:
        await asyncio.sleep(TOKEN_POLL_S)
        ftok = read_token_file()
        if ftok and ftok != TOK["last_file"]:
            TOK["last_file"] = ftok
            if ftok != TOK["active"]:
                TOK["alt"] = TOK["active"]
                TOK["active"] = ftok


async def cloud_request(method, path, json_body=None):
    http = S["http"]
    url = f"{CLOUD}{path}"
    tried = []

    async def _attempt(tok):
        tried.append(tok)
        hdrs = {"Authorization": f"Bearer {tok}"}
        async with http.request(method, url, json=json_body, headers=hdrs) as r:
            try:
                data = await r.json()
            except Exception:
                data = None
            return r.status, data

    cur = TOK["active"]
    status, data = await _attempt(cur)
    if status != 401:
        return status, data

    ftok = read_token_file()
    if ftok:
        TOK["last_file"] = ftok
    candidates = []
    for c in (ftok, TOK["active"], TOK["alt"]):
        if c and c not in tried and c not in candidates:
            candidates.append(c)

    for cand in candidates:
        status, data = await _attempt(cand)
        if status != 401:
            if cand != TOK["active"]:
                TOK["alt"] = cur
                TOK["active"] = cand
            return status, data

    return 401, None


async def worker_loop(wid, ready_at):
    await asyncio.sleep(max(0.0, ready_at - time.time()))
    while True:
        st, data = await cloud_request("GET", f"/v1/workers/{wid}")
        if st == 200 and data and data.get("state") == "ready":
            break
        if st == 404:
            workers.pop(wid, None)
            return
        await asyncio.sleep(0.05)
    S["ready"] = True
    while True:
        if not queue:
            wake.clear()
            try:
                await asyncio.wait_for(wake.wait(), 0.25)
            except asyncio.TimeoutError:
                pass
            continue
        batch = [queue.popleft() for _ in range(min(MAX_BATCH, len(queue)))]
        try:
            st, data = await cloud_request(
                "POST", f"/v1/workers/{wid}/infer",
                json_body={"inputs": [b[0] for b in batch]},
            )
            if st != 200 or not data or "outputs" not in data:
                raise RuntimeError("infer_failed")
            outs = data["outputs"]
            for (_, fut), o in zip(batch, outs):
                if not fut.done():
                    fut.set_result(o)
        except Exception:
            queue.extendleft(reversed(batch))
            wake.set()
            await asyncio.sleep(0.05)


async def add_worker():
    st, w = await cloud_request("POST", "/v1/workers")
    if st != 201 or not w:
        return
    workers[w["id"]] = asyncio.create_task(worker_loop(w["id"], w["ready_at"]))


async def startup(app):
    initial = read_token_file()
    TOK["active"] = initial
    TOK["last_file"] = initial
    S["http"] = aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0))
    app["poller"] = asyncio.create_task(token_poller())
    for _ in range(STATIC_WORKERS):
        await add_worker()


async def healthz(_):
    return web.json_response({"ok": S["ready"]}, status=200 if S["ready"] else 503)


async def predict(req):
    body = await req.json()
    fut = asyncio.get_running_loop().create_future()
    queue.append((body["input"], fut))
    wake.set()
    try:
        out = await fut
    except Exception:
        return web.json_response({"error": "upstream_error"}, status=502)
    return web.json_response({"id": body.get("id"), "output": out})


app = web.Application()
app.on_startup.append(startup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
