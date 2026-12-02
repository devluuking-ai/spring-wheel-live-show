from __future__ import annotations

import asyncio
import os
import tempfile
from pathlib import Path
from typing import Any

import edge_tts
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from starlette.background import BackgroundTask
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
import uvicorn

BASE = Path(__file__).resolve().parent
app = FastAPI(title="Spring Wheel LIVE Bridge")
clients: set[WebSocket] = set()
tiktok_client: Any = None
tiktok_task: asyncio.Task | None = None


class TTSRequest(BaseModel):
    text: str = Field(min_length=1, max_length=450)
    voice: str = "my-MM-NilarNeural"


class ConnectRequest(BaseModel):
    username: str = Field(min_length=1, max_length=80)


async def broadcast(payload: dict[str, Any]) -> None:
    dead: list[WebSocket] = []
    for ws in tuple(clients):
        try:
            await ws.send_json(payload)
        except Exception:
            dead.append(ws)
    for ws in dead:
        clients.discard(ws)


@app.get("/healthz")
async def healthz():
    return {"ok": True, "service": "spring-wheel-live-bridge"}


@app.get("/")
async def home():
    return FileResponse(BASE / "tiktok_live_spring_wheel_16color_v2.html")


@app.websocket("/ws")
async def websocket_events(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    await ws.send_json({"type": "status", "message": "Local backend connected"})
    try:
        while True:
            # Browser heartbeat. On Render Free, inbound WebSocket messages count
            # as activity while the game page remains connected.
            message = await ws.receive_text()
            if message == "ping":
                await ws.send_text("pong")
    except WebSocketDisconnect:
        clients.discard(ws)
    except Exception:
        clients.discard(ws)


@app.post("/tts")
async def make_tts(req: TTSRequest):
    text = req.text.strip()
    if not text:
        raise HTTPException(400, "Text is empty")
    # Voice is selected from a small allowlist to avoid arbitrary service parameters.
    allowed = {"my-MM-NilarNeural", "my-MM-ThihaNeural", "en-US-AvaNeural", "en-US-AndrewNeural"}
    voice = req.voice if req.voice in allowed else "my-MM-NilarNeural"
    tmp = tempfile.NamedTemporaryFile(prefix="springwheel-", suffix=".mp3", delete=False)
    path = Path(tmp.name)
    tmp.close()
    try:
        communicate = edge_tts.Communicate(text, voice, rate="+0%", volume="+0%")
        await communicate.save(str(path))
        return FileResponse(path, media_type="audio/mpeg", filename="announcement.mp3", background=BackgroundTask(path.unlink, missing_ok=True))
    except Exception as exc:
        path.unlink(missing_ok=True)
        raise HTTPException(502, f"Edge TTS failed: {exc}") from exc


async def run_tiktok(username: str):
    global tiktok_client
    try:
        from TikTokLive import TikTokLiveClient
        from TikTokLive.events import CommentEvent, GiftEvent
    except Exception as exc:
        await broadcast({"type": "status", "message": f"TikTokLive package error: {exc}"})
        return

    client = TikTokLiveClient(unique_id=username)
    tiktok_client = client

    @client.on(CommentEvent)
    async def on_comment(event: CommentEvent):
        nickname = getattr(event.user, "nickname", None) or getattr(event.user, "unique_id", "Viewer")
        comment = getattr(event, "comment", "")
        await broadcast({"type": "comment", "username": nickname, "comment": comment})

    @client.on(GiftEvent)
    async def on_gift(event: GiftEvent):
        gift = getattr(event, "gift", None)
        if gift is None:
            return
        # Ignore intermediate streak updates; final event carries total repeat_count.
        if getattr(event, "streaking", False):
            return
        nickname = getattr(event.user, "nickname", None) or getattr(event.user, "unique_id", "Viewer")
        gift_name = getattr(gift, "name", "Gift")
        quantity = max(1, int(getattr(event, "repeat_count", 1) or 1))
        await broadcast({"type": "gift", "username": nickname, "giftName": gift_name, "giftCount": quantity})

    await broadcast({"type": "status", "message": f"Connecting to @{username} LIVE…"})
    try:
        await client.start()
    except Exception as exc:
        await broadcast({"type": "status", "message": f"TikTok LIVE connection failed: {exc}"})
    finally:
        tiktok_client = None
        await broadcast({"type": "status", "message": "TikTok LIVE disconnected"})


@app.post("/connect")
async def connect_live(req: ConnectRequest):
    global tiktok_task
    username = req.username.strip().lstrip("@").replace(" ", "")
    if not username:
        raise HTTPException(400, "TikTok username is required")
    if tiktok_task and not tiktok_task.done():
        raise HTTPException(409, "A TikTok LIVE connection is already running. Stop it first.")
    tiktok_task = asyncio.create_task(run_tiktok(username))
    return {"ok": True, "message": f"Connecting to @{username}…"}


@app.post("/disconnect")
async def disconnect_live():
    global tiktok_client, tiktok_task
    if tiktok_client is not None:
        try:
            await tiktok_client.stop()
        except Exception:
            pass
    if tiktok_task and not tiktok_task.done():
        tiktok_task.cancel()
    tiktok_client = None
    tiktok_task = None
    await broadcast({"type": "status", "message": "TikTok LIVE stopped"})
    return {"ok": True, "message": "Stopped"}


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8765"))
    print(f"Spring Wheel service listening on 0.0.0.0:{port}")
    uvicorn.run(app, host="0.0.0.0", port=port, log_level="info")
