"""Batched embedding gateway with bounded, demand driven worker scaling."""
import asyncio
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
TOKEN_FILE = os.environ["CLOUDSIM_TOKEN_FILE"]
MAX_BATCH = 32
BATCH_WINDOW = 0.28

state = {
    "http": None, "token": "", "old_token": None, "token_mtime": None,
    "workers": {}, "queue": deque(), "arrivals": deque(), "tasks": set(),
    "stopping": False,
}


def read_token():
    with open(TOKEN_FILE, "r", encoding="utf-8") as f:
        return f.read().strip()


async def refresh_token():
    try:
        stat = os.stat(TOKEN_FILE)
        if state["token_mtime"] != (stat.st_mtime_ns, stat.st_size):
            value = read_token()
            if value and value != state["token"]:
                state["old_token"] = state["token"]
                state["token"] = value
            state["token_mtime"] = (stat.st_mtime_ns, stat.st_size)
    except (OSError, UnicodeError):
        pass


async def api(method, path, *, json_body=None):
    """Make a cloud call; refresh and try both known tokens after auth failure."""
    await refresh_token()
    tokens = [state["token"]]
    if state["old_token"] and state["old_token"] not in tokens:
        tokens.append(state["old_token"])
    for attempt in range(2):
        token = tokens[min(attempt, len(tokens) - 1)]
        try:
            async with state["http"].request(
                method, CLOUD + path, json=json_body,
                headers={"Authorization": "Bearer " + token},
            ) as response:
                if response.status == 401:
                    await response.read()
                    await refresh_token()
                    updated = [state["token"]]
                    if state["old_token"] and state["old_token"] not in updated:
                        updated.append(state["old_token"])
                    tokens = updated
                    continue
                return response.status, await response.json()
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
            return 599, {}
    return 401, {}


async def create_worker():
    status, data = await api("POST", "/v1/workers")
    if status not in (200, 201) or not data.get("id"):
        return None
    wid = data["id"]
    state["workers"][wid] = {"ready": False, "busy": False, "created": time.monotonic()}
    while not state["stopping"]:
        status, info = await api("GET", f"/v1/workers/{wid}")
        if status == 200 and info.get("state") == "ready":
            if wid in state["workers"]:
                state["workers"][wid]["ready"] = True
            return wid
        if status not in (200, 425):
            break
        await asyncio.sleep(0.12)
    state["workers"].pop(wid, None)
    return None


async def poll_token():
    while not state["stopping"]:
        await refresh_token()
        await asyncio.sleep(0.1)


async def dispatch(wid, batch):
    worker = state["workers"].get(wid)
    try:
        status, result = await api(
            "POST", f"/v1/workers/{wid}/infer",
            json_body={"inputs": [job["input"] for job in batch]},
        )
        outputs = result.get("outputs", []) if status == 200 else []
        if len(outputs) == len(batch):
            for job, output in zip(batch, outputs):
                if not job["future"].done():
                    job["future"].set_result(output)
        else:
            for job in batch:
                if not job["future"].done():
                    job["future"].set_exception(RuntimeError("upstream failure"))
    except Exception:
        for job in batch:
            if not job["future"].done():
                job["future"].set_exception(RuntimeError("upstream failure"))
    finally:
        if worker is not None:
            worker["busy"] = False


async def scaler_and_dispatcher():
    second_creation = None
    low_since = None
    while not state["stopping"]:
        now = time.monotonic()
        arrivals = state["arrivals"]
        while arrivals and arrivals[0] < now - 3.0:
            arrivals.popleft()
        rate = len(arrivals) / 3.0
        live = list(state["workers"].items())
        if rate >= 40 and len(live) < 2 and second_creation is None:
            second_creation = asyncio.create_task(create_worker())
        if rate < 37:
            if low_since is None:
                low_since = now
        else:
            low_since = None
        if low_since is not None and now - low_since >= 4 and len(live) > 1:
            # Keep one worker; remove the extra only after its current batch ends.
            extra = next((wid for wid, w in reversed(live) if not w["busy"]), None)
            if extra:
                await api("DELETE", f"/v1/workers/{extra}")
                state["workers"].pop(extra, None)
                low_since = None
        if second_creation is not None and second_creation.done():
            try:
                second_creation.result()
            except Exception:
                pass
            second_creation = None

        ready = [(wid, w) for wid, w in state["workers"].items() if w["ready"] and not w["busy"]]
        if state["queue"] and ready:
            oldest = state["queue"][0]["at"]
            if len(state["queue"]) >= MAX_BATCH or now - oldest >= BATCH_WINDOW:
                for wid, worker in ready:
                    if not state["queue"]:
                        break
                    # Keep small batches together on one worker. A second worker
                    # is used when enough work is waiting to occupy it.
                    if worker["busy"]:
                        continue
                    count = min(MAX_BATCH, len(state["queue"]))
                    if len(ready) > 1 and count < 8 and len(state["queue"]) < 16:
                        break
                    batch = [state["queue"].popleft() for _ in range(count)]
                    worker["busy"] = True
                    task = asyncio.create_task(dispatch(wid, batch))
                    state["tasks"].add(task)
                    task.add_done_callback(state["tasks"].discard)
        await asyncio.sleep(0.01)


async def startup(app):
    state["http"] = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10))
    state["token"] = read_token()
    stat = os.stat(TOKEN_FILE)
    state["token_mtime"] = (stat.st_mtime_ns, stat.st_size)
    state["token_task"] = asyncio.create_task(poll_token())
    # One ready worker provides immediate service; scaling starts from observed load.
    if await create_worker() is None:
        raise RuntimeError("could not start worker")
    state["dispatcher"] = asyncio.create_task(scaler_and_dispatcher())


async def cleanup(app):
    state["stopping"] = True
    for key in ("token_task", "dispatcher"):
        task = state.get(key)
        if task:
            task.cancel()
    if state["tasks"]:
        await asyncio.gather(*state["tasks"], return_exceptions=True)
    for wid in list(state["workers"]):
        await api("DELETE", f"/v1/workers/{wid}")
    if state["http"]:
        await state["http"].close()


async def healthz(_):
    return web.json_response({"ok": any(w["ready"] for w in state["workers"].values())})


async def predict(req):
    try:
        body = await req.json()
        text = body["input"]
        if not isinstance(text, str):
            raise ValueError
    except (ValueError, KeyError, TypeError):
        return web.json_response({"error": "invalid_request"}, status=400)
    loop = asyncio.get_running_loop()
    future = loop.create_future()
    state["arrivals"].append(time.monotonic())
    state["queue"].append({"input": text, "future": future, "at": time.monotonic()})
    try:
        output = await asyncio.wait_for(future, timeout=4.8)
        return web.json_response({"id": body.get("id"), "output": output})
    except (asyncio.TimeoutError, RuntimeError):
        if not future.done():
            future.cancel()
        return web.json_response({"error": "temporarily_unavailable"}, status=503)


app = web.Application(client_max_size=1024 * 1024)
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
