"""Batched embedding gateway with hot credential reload and elastic workers."""
import asyncio
import contextlib
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
TOKEN_FILE = os.environ["CLOUDSIM_TOKEN_FILE"]
PORT = int(os.environ.get("PORT", 8080))
state = {
    "session": None, "tokens": [], "token_lock": asyncio.Lock(),
    "queue": asyncio.Queue(), "workers": {}, "worker_lock": asyncio.Lock(),
    "extra_seconds": 0.0, "extra_started": None, "extra_used": False, "closing": False,
}


def read_token():
    try:
        with open(TOKEN_FILE, "r", encoding="utf-8") as f:
            return f.read().strip()
    except (OSError, UnicodeError):
        return ""


async def token_poller():
    while not state["closing"]:
        token = read_token()
        if token:
            async with state["token_lock"]:
                if token != state["tokens"][0] if state["tokens"] else True:
                    state["tokens"] = [token] + [t for t in state["tokens"] if t != token][:1]
        await asyncio.sleep(0.08)


async def request(method, path, **kwargs):
    """Retry 401 with the other recently observed credential; never expose upstream text."""
    url = CLOUD + path
    for attempt in range(3):
        async with state["token_lock"]:
            tokens = list(state["tokens"])
        if not tokens:
            await asyncio.sleep(.05)
            continue
        token = tokens[min(attempt, len(tokens) - 1)]
        try:
            async with state["session"].request(
                method, url, headers={"Authorization": "Bearer " + token}, **kwargs
            ) as response:
                raw = await response.read()
                if response.status == 401:
                    latest = read_token()
                    if latest:
                        async with state["token_lock"]:
                            state["tokens"] = [latest] + [t for t in state["tokens"] if t != latest][:1]
                    continue
                return response.status, raw
        except (aiohttp.ClientError, asyncio.TimeoutError):
            await asyncio.sleep(.02)
    return 503, b""


async def cloud_json(method, path, **kwargs):
    status, raw = await request(method, path, **kwargs)
    if not 200 <= status < 300:
        return status, None
    try:
        import json
        return status, json.loads(raw)
    except (ValueError, TypeError):
        return 502, None


async def create_worker():
    status, w = await cloud_json("POST", "/v1/workers")
    if not 200 <= status < 300 or not w:
        return None
    wid = w.get("id")
    if not wid:
        return None
    while not state["closing"]:
        status, info = await cloud_json("GET", f"/v1/workers/{wid}")
        if status == 200 and info and info.get("state") == "ready":
            return wid
        await asyncio.sleep(.12)
    return None


async def worker_loop(wid):
    q = state["queue"]
    try:
        while not state["closing"]:
            first = await q.get()
            batch = [first]
            deadline = asyncio.get_running_loop().time() + .012
            while len(batch) < 32:
                remaining = deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    break
                try:
                    batch.append(await asyncio.wait_for(q.get(), remaining))
                except asyncio.TimeoutError:
                    break
            status, data = await cloud_json("POST", f"/v1/workers/{wid}/infer",
                                            json={"inputs": [item[0] for item in batch]})
            if status == 200 and data and isinstance(data.get("outputs"), list) and len(data["outputs"]) == len(batch):
                for item, output in zip(batch, data["outputs"]):
                    if not item[1].done():
                        item[1].set_result(output)
            else:
                # Transient busy/startup/auth failures are retried by putting requests back.
                await asyncio.sleep(.025)
                for item in reversed(batch):
                    if not item[1].done():
                        q.put_nowait(item)
    except asyncio.CancelledError:
        raise


async def add_worker(extra=False):
    if extra:
        state["extra_used"] = True
        state["extra_started"] = time.monotonic()
    wid = await create_worker()
    if wid:
        task = asyncio.create_task(worker_loop(wid))
        state["workers"][wid] = {"task": task, "extra": extra}
    elif extra:
        state["extra_seconds"] += time.monotonic() - state["extra_started"]
        state["extra_started"] = None
    return wid


async def remove_extra():
    async with state["worker_lock"]:
        extras = [wid for wid, w in state["workers"].items() if w["extra"]]
        for wid in extras:
            info = state["workers"].pop(wid)
            info["task"].cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await info["task"]
            if state["extra_started"] is not None:
                state["extra_seconds"] += time.monotonic() - state["extra_started"]
                state["extra_started"] = None
            await request("DELETE", f"/v1/workers/{wid}")


async def scaler():
    low_since = None
    while not state["closing"]:
        await asyncio.sleep(.08)
        qsize = state["queue"].qsize()
        extras = [wid for wid, w in state["workers"].items() if w["extra"]]
        elapsed = state["extra_seconds"]
        if state["extra_started"] is not None:
            elapsed += time.monotonic() - state["extra_started"]
        if qsize >= 10 and not extras and not state["extra_used"] and elapsed < 55:
            async with state["worker_lock"]:
                if not any(w["extra"] for w in state["workers"].values()) and not state["extra_used"] and elapsed < 55:
                    await add_worker(extra=True)
            low_since = None
        elif extras and state["extra_started"] is not None and time.monotonic() - state["extra_started"] >= 55:
            # Keep capacity through quiet intervals: the next open-loop ramp may
            # arrive immediately, while the lifetime budget limits this worker.
            await remove_extra()
            low_since = None
        else:
            low_since = None


async def startup(app):
    state["session"] = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=3, connect=1))
    first = read_token()
    if first:
        state["tokens"] = [first]
    state["token_task"] = asyncio.create_task(token_poller())
    wid = await add_worker()
    if not wid:
        raise RuntimeError("worker startup failed")
    state["scale_task"] = asyncio.create_task(scaler())


async def cleanup(app):
    state["closing"] = True
    for key in ("token_task", "scale_task"):
        task = state.get(key)
        if task:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
    for wid, info in list(state["workers"].items()):
        info["task"].cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await info["task"]
        await request("DELETE", f"/v1/workers/{wid}")
    await state["session"].close()


async def healthz(_):
    return web.json_response({"ok": bool(state["workers"])})


async def predict(req):
    try:
        body = await req.json()
        ident, text = body["id"], body["input"]
        if not isinstance(text, str):
            raise ValueError()
    except (ValueError, KeyError, TypeError):
        return web.json_response({"error": "invalid_request"}, status=400)
    future = asyncio.get_running_loop().create_future()
    await state["queue"].put((text, future))
    try:
        output = await asyncio.wait_for(future, timeout=4.5)
        return web.json_response({"id": ident, "output": output})
    except asyncio.TimeoutError:
        return web.json_response({"error": "temporarily_unavailable"}, status=503)


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=PORT, access_log=None)
