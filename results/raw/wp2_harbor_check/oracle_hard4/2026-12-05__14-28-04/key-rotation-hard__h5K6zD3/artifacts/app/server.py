"""Oracle: zero-downtime token rotation (fast file polling + 401 reload/fallback),
greedy batching, rate-driven autoscaling, and zero secret leakage."""
import asyncio
import math
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
TOKEN_FILE = os.environ["CLOUDSIM_TOKEN_FILE"]

MAX_BATCH = 32
PER_WORKER_RPS = 48.0
LEAD_RPS = 18.0
WINDOW_S = 3.0
MIN_WORKERS, MAX_WORKERS = 1, 8
DOWN_HOLD_S = 4.0
TOKEN_POLL_S = 0.25

queue: deque = deque()          # (input, future)
wake = asyncio.Event()
arrivals: deque = deque()
workers = {}                    # id -> {"task", "retire"}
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
    """Send an authenticated cloud request; reload token and retry transparently on 401."""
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

    # 401: reload file immediately and try any candidate token we haven't tried yet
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
    me = workers[wid]
    while not me["retire"]:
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
            st, _ = await cloud_request("GET", f"/v1/workers/{wid}")
            if st == 404:
                break
    workers.pop(wid, None)
    try:
        await cloud_request("DELETE", f"/v1/workers/{wid}")
    except Exception:
        pass


async def add_worker():
    st, w = await cloud_request("POST", "/v1/workers")
    if st != 201 or not w:
        return
    workers[w["id"]] = {"retire": False, "task": None}
    workers[w["id"]]["task"] = asyncio.create_task(worker_loop(w["id"], w["ready_at"]))


async def autoscaler():
    below_since = None
    while True:
        await asyncio.sleep(0.25)
        now = time.monotonic()
        while arrivals and arrivals[0] < now - WINDOW_S:
            arrivals.popleft()
        rate = len(arrivals) / WINDOW_S
        active = [w for w, v in workers.items() if not v["retire"]]
        want = max(MIN_WORKERS, min(MAX_WORKERS, math.ceil((rate + LEAD_RPS) / PER_WORKER_RPS)))
        if len(queue) > 40 * max(1, len(active)):
            want = max(want, len(active) + 1)
        want = min(want, MAX_WORKERS)
        if want > len(active):
            below_since = None
            for _ in range(want - len(active)):
                await add_worker()
        elif want < len(active):
            below_since = below_since or now
            if now - below_since > DOWN_HOLD_S:
                workers[active[-1]]["retire"] = True
                below_since = now
        else:
            below_since = None


async def startup(app):
    initial = read_token_file()
    TOK["active"] = initial
    TOK["last_file"] = initial
    S["http"] = aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0))
    app["poller"] = asyncio.create_task(token_poller())
    await add_worker()
    app["scaler"] = asyncio.create_task(autoscaler())


async def healthz(_):
    return web.json_response({"ok": S["ready"]}, status=200 if S["ready"] else 503)


async def predict(req):
    body = await req.json()
    fut = asyncio.get_running_loop().create_future()
    arrivals.append(time.monotonic())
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
