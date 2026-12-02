from __future__ import annotations

import asyncio
import logging
import os
import tempfile
from pathlib import Path
from typing import Any

import edge_tts
import uvicorn
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from starlette.background import BackgroundTask

BASE = Path(__file__).resolve().parent
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("springwheel")
app = FastAPI(title="Spring Wheel LIVE Bridge")
clients: set[WebSocket] = set()
tiktok_client: Any = None
tiktok_task: asyncio.Task | None = None
live_state: dict[str, Any] = {"status": "disconnected", "username": None, "detail": "Not connected"}


class TTSRequest(BaseModel):
    text: str = Field(min_length=1, max_length=450)
    voice: str = "my-MM-NilarNeural"


class ConnectRequest(BaseModel):
    username: str = Field(min_length=1, max_length=80)


async def set_live_status(status: str, message: str, **extra: Any) -> None:
    live_state.update({"status": status, "detail": message, **extra})
    await broadcast({"type": "status", "message": message, "liveStatus": live_state.copy()})
    log.info("TikTok LIVE status=%s detail=%s", status, message)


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
    return {"ok": True, "service": "spring-wheel-live-bridge", "version": "5.2"}


@app.get("/api/live-status")
async def api_live_status():
    return live_state.copy()


@app.get("/")
async def home():
    return FileResponse(BASE / "tiktok_live_spring_wheel_16color_v2.html")


@app.websocket("/ws")
async def websocket_events(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    await ws.send_json({"type": "status", "message": "Render backend connected", "liveStatus": live_state.copy()})
    try:
        while True:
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
    allowed = {"my-MM-NilarNeural", "my-MM-ThihaNeural", "en-US-AvaNeural", "en-US-AndrewNeural"}
    voice = req.voice if req.voice in allowed else "my-MM-NilarNeural"
    tmp = tempfile.NamedTemporaryFile(prefix="springwheel-", suffix=".mp3", delete=False)
    path = Path(tmp.name)
    tmp.close()
    try:
        await edge_tts.Communicate(text, voice, rate="+0%", volume="+0%").save(str(path))
        return FileResponse(path, media_type="audio/mpeg", filename="announcement.mp3", background=BackgroundTask(path.unlink, missing_ok=True))
    except Exception as exc:
        path.unlink(missing_ok=True)
        log.exception("Edge TTS failed")
        raise HTTPException(502, f"Edge TTS failed: {exc}") from exc


async def run_tiktok(username: str) -> None:
    global tiktok_client
    client = None
    ended_normally = False
    try:
        from TikTokLive import TikTokLiveClient
        from TikTokLive.events import ConnectEvent, DisconnectEvent, CommentEvent, GiftEvent

        client = TikTokLiveClient(unique_id=username)
        tiktok_client = client

        @client.on(ConnectEvent)
        async def on_connect(event: ConnectEvent):
            room_id = getattr(client, "room_id", None)
            await set_live_status("connected", f"Connected to @{username} LIVE", username=username, room_id=room_id)

        @client.on(DisconnectEvent)
        async def on_disconnect(event: DisconnectEvent):
            await set_live_status("disconnected", f"TikTok disconnected from @{username}; stream may have ended", username=username)

        @client.on(CommentEvent)
        async def on_comment(event: CommentEvent):
            user = getattr(event, "user", None)
            nickname = (getattr(user, "nickname", None) or getattr(user, "unique_id", None) or "Viewer")
            comment = getattr(event, "comment", None) or getattr(event, "content", "") or ""
            log.info("TikTok comment from %s", nickname)
            await broadcast({"type": "comment", "username": str(nickname), "comment": str(comment)})

        @client.on(GiftEvent)
        async def on_gift(event: GiftEvent):
            gift = getattr(event, "gift", None)
            user = getattr(event, "user", None)
            if gift is None or user is None:
                return
            # For streakable gifts, process only the final event. Non-streak gifts pass immediately.
            if getattr(event, "streaking", False):
                return
            nickname = getattr(user, "nickname", None) or getattr(user, "unique_id", "Viewer")
            gift_name = getattr(gift, "name", None) or "Gift"
            quantity = max(1, int(getattr(event, "repeat_count", 1) or 1))
            log.info("TikTok gift from %s: %sx %s", nickname, quantity, gift_name)
            await broadcast({"type": "gift", "username": str(nickname), "giftName": str(gift_name), "giftCount": quantity})

        await set_live_status("connecting", f"Looking for @{username} LIVE…", username=username)
        # TikTokLive 7.x start() returns a task; awaiting it keeps this managed task alive
        # until the stream disconnects or the library reports an error.
        task = await client.start()
        if isinstance(task, asyncio.Task):
            await task
        ended_normally = True
        log.info("TikTok client task ended for @%s", username)
    except asyncio.CancelledError:
        log.info("TikTok connection cancelled for @%s", username)
        raise
    except Exception as exc:
        log.exception("TikTok LIVE connection failed for @%s", username)
        # Preserve the real error instead of immediately overwriting it with a generic disconnected status.
        await set_live_status("error", f"TikTok connection failed: {type(exc).__name__}: {exc}", username=username)
    finally:
        tiktok_client = None
        if ended_normally and live_state.get("status") != "error":
            await set_live_status("disconnected", f"TikTok LIVE connection ended for @{username}", username=username)


@app.post("/connect")
async def connect_live(req: ConnectRequest):
    global tiktok_task
    username = req.username.strip().lstrip("@").replace(" ", "")
    if not username:
        raise HTTPException(400, "TikTok username is required")
    if tiktok_task and not tiktok_task.done():
        raise HTTPException(409, "A TikTok LIVE connection is already running. Press Stop first.")
    live_state.update({"status": "connecting", "username": username, "detail": f"Looking for @{username} LIVE…"})
    tiktok_task = asyncio.create_task(run_tiktok(username), name=f"tiktok-live-{username}")
    await broadcast({"type": "status", "message": live_state["detail"], "liveStatus": live_state.copy()})
    return {"ok": True, "message": live_state["detail"], "status": live_state.copy()}


@app.post("/disconnect")
async def disconnect_live():
    global tiktok_client, tiktok_task
    if tiktok_client is not None:
        try:
            await tiktok_client.disconnect()
        except Exception:
            log.exception("TikTok graceful disconnect failed")
    if tiktok_task and not tiktok_task.done():
        tiktok_task.cancel()
        try:
            await tiktok_task
        except (asyncio.CancelledError, Exception):
            pass
    tiktok_client = None
    tiktok_task = None
    await set_live_status("disconnected", "TikTok LIVE stopped by user", username=None)
    return {"ok": True, "message": "Stopped"}


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8765"))
    log.info("Spring Wheel service listening on 0.0.0.0:%s", port)
    uvicorn.run(app, host="0.0.0.0", port=port, log_level="info")
