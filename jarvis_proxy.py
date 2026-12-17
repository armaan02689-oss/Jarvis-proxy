"""jarvis_proxy.py — JARVIS voice proxy server.

Routes the WebSocket Gemini Live connection through your server using
YOUR API key. JARVIS clients never need their own key.
"""
from __future__ import annotations

import asyncio
import json
import os

from fastapi import FastAPI, WebSocket, WebSocketDisconnect

try:
    import websockets
except ImportError:
    websockets = None

GEMINI_KEY = os.environ.get("GEMINI_API_KEY", "")
GEMINI_LIVE_HOST = "generativelanguage.googleapis.com"


def gemini_live_url(model: str, api_version: str = "v1alpha") -> str:
    model_short = model.replace("models/", "")
    return (
        f"wss://{GEMINI_LIVE_HOST}/ws/google.ai.generativelanguage."
        f"{api_version}.GenerativeService.BidiGenerateContent"
        f"?key={GEMINI_KEY}"
    )


app = FastAPI(title="JARVIS Proxy")


@app.get("/health")
async def health():
    return {"ok": True, "has_key": bool(GEMINI_KEY), "service": "jarvis-proxy"}


@app.get("/")
async def root():
    return {"service": "jarvis-proxy", "status": "running"}


@app.websocket("/ws/live")
async def live_proxy(client_ws: WebSocket):
    await client_ws.accept()

    if not GEMINI_KEY:
        await client_ws.send_json({"error": "No Gemini key configured"})
        await client_ws.close()
        return

    if websockets is None:
        await client_ws.send_json({"error": "websockets library missing"})
        await client_ws.close()
        return

    model = "models/gemini-3.1-flash-live-preview"
    api_version = "v1alpha"

    try:
        first = await asyncio.wait_for(client_ws.receive_text(), timeout=5.0)
        cfg = json.loads(first)
        model = cfg.get("model", model)
        api_version = cfg.get("api_version", api_version)
    except Exception:
        pass

    upstream_url = gemini_live_url(model, api_version)
    print(f"[Proxy] Opening upstream: {upstream_url[:80]}...")

    try:
        async with websockets.connect(
            upstream_url,
            ping_interval=None,
            ping_timeout=None,
            max_size=None,
        ) as gemini_ws:

            async def client_to_gemini():
                try:
                    while True:
                        msg = await client_ws.receive()
                        if msg.get("type") == "websocket.disconnect":
                            break
                        if msg.get("text"):
                            await gemini_ws.send(msg["text"])
                        elif msg.get("bytes"):
                            await gemini_ws.send(msg["bytes"])
                except WebSocketDisconnect:
                    pass
                except Exception as e:
                    print(f"[Proxy] client->gemini error: {e}")

            async def gemini_to_client():
                try:
                    async for msg in gemini_ws:
                        if isinstance(msg, bytes):
                            await client_ws.send_bytes(msg)
                        else:
                            await client_ws.send_text(msg)
                except Exception as e:
                    print(f"[Proxy] gemini->client error: {e}")

            await asyncio.gather(
                client_to_gemini(),
                gemini_to_client(),
                return_exceptions=True,
            )
    except Exception as e:
        print(f"[Proxy] Upstream connect failed: {e}")
        try:
            await client_ws.send_json({"error": f"Upstream failed: {e}"})
        except Exception:
            pass
    finally:
        try:
            await client_ws.close()
        except Exception:
            pass