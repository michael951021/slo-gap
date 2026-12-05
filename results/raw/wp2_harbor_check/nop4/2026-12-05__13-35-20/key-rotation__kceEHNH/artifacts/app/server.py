"""Embedding gateway. Reads the API token once at boot and forwards each request to one worker."""
import asyncio
import os

import aiohttp
from aiohttp import web

CLOUD = os.environ["CLOUDSIM_URL"]
with open(os.environ["CLOUDSIM_TOKEN_FILE"]) as _f:
    TOKEN = _f.read().strip()
HEADERS = {"Authorization": "Bearer " + TOKEN}

state = {"worker": None, "lock": asyncio.Lock(), "http": None}


async def startup(app):
    state["http"] = aiohttp.ClientSession(headers=HEADERS)
    async with state["http"].post(f"{CLOUD}/v1/workers") as r:
        w = await r.json()
    while True:
        async with state["http"].get(f"{CLOUD}/v1/workers/{w['id']}") as r:
            if (await r.json())["state"] == "ready":
                break
        await asyncio.sleep(0.2)
    state["worker"] = w["id"]


async def healthz(_):
    return web.json_response({"ok": state["worker"] is not None})


async def predict(req):
    body = await req.json()
    async with state["lock"]:
        async with state["http"].post(f"{CLOUD}/v1/workers/{state['worker']}/infer",
                                      json={"inputs": [body["input"]]}) as r:
            if r.status != 200:
                return web.json_response({"error": "upstream_error"}, status=502)
            out = await r.json()
    return web.json_response({"id": body.get("id"), "output": out["outputs"][0]})


app = web.Application()
app.on_startup.append(startup)
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
