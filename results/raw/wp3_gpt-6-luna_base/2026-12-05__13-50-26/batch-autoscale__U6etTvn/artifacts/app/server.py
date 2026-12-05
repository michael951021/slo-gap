"""Batched, elastic embedding gateway."""
import asyncio
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"].rstrip("/")
HEADERS = {"Authorization": "Bearer " + os.environ["CLOUDSIM_TOKEN"]}
state = {"http": None, "workers": [], "pending": deque(), "created": 0, "provisioning": 0,
         "lock": asyncio.Lock(), "counter": 0, "samples": deque(maxlen=240)}


async def cloud_json(method, path, **kwargs):
    async with state["http"].request(method, CLOUD + path, **kwargs) as resp:
        data = await resp.json()
        if resp.status >= 400:
            raise RuntimeError(f"cloud {resp.status}: {data}")
        return data


async def make_worker():
    try:
        w = await cloud_json("POST", "/v1/workers")
    except Exception:
        async with state["lock"]:
            state["provisioning"] -= 1
        return
    item = {"id": w["id"], "ready": False, "queue": asyncio.Queue(), "task": None}
    async with state["lock"]:
        state["workers"].append(item)
        state["created"] += 1
        state["provisioning"] -= 1
    while True:
        try:
            status = await cloud_json("GET", f"/v1/workers/{item['id']}")
            if status["state"] == "ready":
                break
        except Exception:
            pass
        await asyncio.sleep(.15)
    item["ready"] = True
    item["task"] = asyncio.create_task(worker_loop(item))


async def worker_loop(worker):
    q = worker["queue"]
    while True:
        first = await q.get()
        worker["busy"] = True
        batch = [first]
        deadline = time.monotonic() + .35
        target = worker.get("batch_target", 4)
        while len(batch) < 32:
            # If work has accumulated while the GPU was busy, drain it immediately.
            while len(batch) < 32:
                try:
                    batch.append(q.get_nowait())
                except asyncio.QueueEmpty:
                    break
            if len(batch) >= target or time.monotonic() >= deadline:
                break
            try:
                batch.append(await asyncio.wait_for(q.get(), deadline - time.monotonic()))
            except asyncio.TimeoutError:
                break
        try:
            result = await cloud_json("POST", f"/v1/workers/{worker['id']}/infer",
                                      json={"inputs": [x[0] for x in batch]})
            outputs = result["outputs"]
            for (_, fut), output in zip(batch, outputs):
                if not fut.done():
                    fut.set_result(output)
            if len(outputs) != len(batch):
                raise RuntimeError("bad output count")
        except Exception as exc:
            for _, fut in batch:
                if not fut.done():
                    fut.set_exception(exc)
        finally:
            worker["busy"] = False


async def scaler():
    # Keep a short arrival history and provision ahead of the measured load.
    while True:
        now = time.monotonic()
        async with state["lock"]:
            history = [t for t in state["samples"] if now - t <= 2.0]
            # The sample history is maintained by predict; this branch only reads it.
            recent_rate = sum(1 for t in history if now - t <= 1.0)
            workers = list(state["workers"])
            live = [w for w in workers if not w.get("retiring")]
            # Include a small lead term: the 3s cold start otherwise misses ramps.
            older = [t for t in history if 1.0 < now - t <= 2.0]
            old_rate = len(older)
            rate = (recent_rate + old_rate) / 2.0
            predicted = rate + min(8.0, max(0.0, recent_rate - old_rate))
            desired = 1 if predicted < 30 else (2 if predicted < 50 else 3)
            ready_count = sum(1 for w in live if w["ready"])
            creating = len(live) - ready_count
            if len(state["workers"]) + state["provisioning"] < desired and len(state["workers"]) < 3:
                state["provisioning"] += 1
                asyncio.create_task(make_worker())
            # Shed surplus only after a quiet period; never delete a worker with queued work.
            elif desired < len(live):
                state.setdefault("low_since", now)
                surplus = [w for w in live if w["ready"]]
                if len(live) > desired and surplus and now - state["low_since"] > 1.5:
                    victim = surplus[-1]
                    victim["retiring"] = True
                    asyncio.create_task(retire(victim))
            else:
                state.pop("low_since", None)
            if len(state["workers"]) + state["provisioning"] < desired:
                state["last_scale_up"] = now
            target_batch = max(4, min(32, int(predicted / max(1, desired) * .35 + .5)))
            for worker in live:
                worker["batch_target"] = target_batch
        await asyncio.sleep(.25)


async def retire(worker):
    while not worker["queue"].empty() or worker.get("busy"):
        await asyncio.sleep(.01)
    try:
        await cloud_json("DELETE", f"/v1/workers/{worker['id']}")
    except Exception:
        pass
    async with state["lock"]:
        state["workers"] = [w for w in state["workers"] if w is not worker]


async def dispatch():
    while True:
        if state["pending"]:
            text, fut = state["pending"].popleft()
        else:
            text, fut = None, None
        if text is None:
            await asyncio.sleep(.001)
            continue
        ready = [w for w in state["workers"] if w["ready"] and not w.get("retiring")]
        if not ready:
            state["pending"].appendleft((text, fut))
            await asyncio.sleep(.005)
            continue
        state["counter"] += 1
        worker = ready[state["counter"] % len(ready)]
        await worker["queue"].put((text, fut))


async def startup(app):
    state["http"] = aiohttp.ClientSession(headers=HEADERS,
                                          timeout=aiohttp.ClientTimeout(total=10))
    await make_worker()
    state["scaler_task"] = asyncio.create_task(scaler())
    state["dispatch_task"] = asyncio.create_task(dispatch())


async def cleanup(app):
    for key in ("scaler_task", "dispatch_task"):
        task = state.get(key)
        if task:
            task.cancel()
    if state["http"]:
        await state["http"].close()


async def healthz(_):
    return web.json_response({"ok": any(w["ready"] for w in state["workers"])})


async def predict(req):
    body = await req.json()
    fut = asyncio.get_running_loop().create_future()
    async with state["lock"]:
        state["samples"].append(time.monotonic())
    state["pending"].append((body["input"], fut))
    try:
        output = await asyncio.wait_for(fut, 4.8)
    except Exception:
        return web.json_response({"error": "inference unavailable"}, status=503)
    return web.json_response({"id": body.get("id"), "output": output})


app = web.Application()
app.on_startup.append(startup)
app.on_cleanup.append(cleanup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
