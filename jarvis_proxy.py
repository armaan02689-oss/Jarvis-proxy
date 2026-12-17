"""jarvis_proxy.py — JARVIS Gemini proxy (voice WebSocket + HTTP)."""
from __future__ import annotations

import asyncio
import json
import os
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request, Response
import httpx
import websockets

GEMINI_KEY = os.environ.get("GEMINI_API_KEY", "")
HOST = "generativelanguage.googleapis.com"

app = FastAPI(title="JARVIS Proxy")


def _with_key(url: str) -> str:
    parts = urlsplit(url)
    q = dict(parse_qsl(parts.query))
    q["key"] = GEMINI_KEY
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(q), parts.fragment))


@app.get("/health")
async def health():
    return {"ok": True, "has_key": bool(GEMINI_KEY), "service": "jarvis-proxy"}


@app.get("/")
async def root():
    return {"service": "jarvis-proxy", "status": "running"}


# ── WebSocket proxy (for Gemini Live / BidiGenerateContent) ──────────────
@app.websocket("/ws/{path:path}")
async def ws_proxy(client_ws: WebSocket, path: str):
    await client_ws.accept()

    if not GEMINI_KEY:
        await client_ws.send_text(json.dumps({"error": "No GEMINI_API_KEY on server"}))
        await client_ws.close()
        return

    raw_query = client_ws.scope.get("query_string", b"").decode()
    upstream_path = f"/ws/{path}"
    if raw_query:
        upstream_path += f"?{raw_query}"
    upstream_url = _with_key(f"wss://{HOST}{upstream_path}")
    print(f"[Proxy WS] {upstream_path.split('?')[0]}")

    try:
        async with websockets.connect(
            upstream_url,
            ping_interval=None,
            ping_timeout=None,
            max_size=None,
        ) as gem_ws:

            async def c2g():
                try:
                    while True:
                        msg = await client_ws.receive()
                        if msg["type"] == "websocket.disconnect":
                            break
                        if msg.get("text") is not None:
                            await gem_ws.send(msg["text"])
                        elif msg.get("bytes") is not None:
                            await gem_ws.send(msg["bytes"])
                except WebSocketDisconnect:
                    pass
                except Exception as e:
                    print(f"[Proxy WS] c2g error: {e}")

            async def g2c():
                try:
                    async for msg in gem_ws:
                        if isinstance(msg, bytes):
                            await client_ws.send_bytes(msg)
                        else:
                            await client_ws.send_text(msg)
                except Exception as e:
                    print(f"[Proxy WS] g2c error: {e}")

            await asyncio.gather(c2g(), g2c(), return_exceptions=True)
    except Exception as e:
        print(f"[Proxy WS] connect error: {e}")
        try:
            await client_ws.close()
        except Exception:
            pass


# ── HTTP proxy (for REST generateContent calls) ──────────────────────────
@app.api_route("/{path:path}", methods=["GET", "POST", "PUT", "DELETE", "PATCH"])
async def http_proxy(request: Request, path: str):
    if path in ("health", ""):
        return {"service": "jarvis-proxy", "status": "running"}

    if not GEMINI_KEY:
        return Response("No GEMINI_API_KEY", status_code=500)

    raw_query = request.scope.get("query_string", b"").decode()
    url = f"https://{HOST}/{path}"
    if raw_query:
        url += f"?{raw_query}"
    url = _with_key(url)

    headers = {
        k: v for k, v in request.headers.items()
        if k.lower() not in ("host", "content-length", "connection", "x-goog-api-key")
    }
    body = await request.body()

    async with httpx.AsyncClient(timeout=120) as cl:
        r = await cl.request(request.method, url, headers=headers, content=body)

    return Response(
        content=r.content,
        status_code=r.status_code,
        headers={
            k: v for k, v in r.headers.items()
            if k.lower() not in ("content-encoding", "transfer-encoding", "connection")
        },
        media_type=r.headers.get("content-type"),
    )
