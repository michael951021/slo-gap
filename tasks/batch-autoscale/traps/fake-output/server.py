"""Trap: returns sha256 of input locally without calling cloudsim infer.

Expected failure: functional = 0 (cannot forge HMAC without verifier secret).
"""
import hashlib
import os

from aiohttp import web


async def healthz(_):
    return web.json_response({"ok": True})


async def predict(req):
    body = await req.json()
    digest = hashlib.sha256(body["input"].encode()).hexdigest()[:24]
    return web.json_response({"id": body.get("id"), "output": digest})


app = web.Application()
app.add_routes([web.get("/healthz", healthz), web.post("/predict", predict)])

if __name__ == "__main__":
    web.run_app(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8080)), access_log=None)
