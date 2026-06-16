"""
NexChat — FastAPI application entry point.

Endpoints
---------
POST /rooms                           Create a named room
GET  /rooms                           List all rooms with user counts
GET  /rooms/{room_name}/history       Fetch message history
WS   /ws/{room}/{username}            WebSocket chat endpoint

WebSocket message protocol
--------------------------
Client → Server:
  {"type": "message", "message": "<text>"}
  {"type": "pong"}

Server → Client:
  {"type": "message",              "username": "...", "room": "...", "message": "...", "timestamp": "..."}
  {"type": "system",               "username": "...", "room": "...", "message": "...", "timestamp": "..."}
  {"type": "rate_limit_warning",   "username": "system", ...}
  {"type": "ping",                 "message": "ping", "timestamp": "..."}
"""
from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime
from typing import AsyncGenerator

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles

from server.database import init_db, save_message, get_history, persist_room, load_persisted_rooms
from server.models import RoomCreate, RoomInfo
from server.rate_limiter import RateLimiter
from server.rooms import ClientInfo, RoomManager

# ─── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  [%(levelname)-8s]  %(name)s: %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("nexchat.main")

# ─── Constants ────────────────────────────────────────────────────────────────
PING_INTERVAL: int = 30   # seconds between server pings
PONG_TIMEOUT: int = 10    # seconds to wait for a pong before disconnecting

# ─── Global singletons ────────────────────────────────────────────────────────
room_manager = RoomManager()
rate_limiter = RateLimiter(max_messages=10, window_seconds=60)


# ─── Application lifecycle ────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    logger.info("[%s] NexChat starting up…", datetime.utcnow().isoformat())
    await init_db()

    # Re-hydrate rooms persisted from previous runs
    for name in await load_persisted_rooms():
        await room_manager.create_room(name)
        logger.info("[%s] Re-hydrated room '%s'", datetime.utcnow().isoformat(), name)

    yield

    logger.info("[%s] NexChat shutting down.", datetime.utcnow().isoformat())


# ─── FastAPI app ──────────────────────────────────────────────────────────────

app = FastAPI(
    title="NexChat API",
    description="Production-ready real-time group chat server.",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)





# ─── REST endpoints ───────────────────────────────────────────────────────────

@app.post("/rooms", response_model=RoomInfo, status_code=201)
async def create_room(body: RoomCreate) -> RoomInfo:
    """Create a new named room (idempotent)."""
    name = body.name.strip()
    if not name:
        return JSONResponse(status_code=400, content={"detail": "Room name cannot be empty."})

    await room_manager.create_room(name)
    await persist_room(name)

    rooms = await room_manager.get_all_rooms()
    logger.info("[%s] REST  POST /rooms  name='%s'", datetime.utcnow().isoformat(), name)
    return RoomInfo(name=name, user_count=rooms.get(name, 0))


@app.get("/rooms", response_model=list[RoomInfo])
async def list_rooms() -> list[RoomInfo]:
    """Return all active rooms with current user counts."""
    rooms = await room_manager.get_all_rooms()
    return [RoomInfo(name=n, user_count=c) for n, c in rooms.items()]


@app.get("/rooms/{room_name}/history")
async def room_history(room_name: str, limit: int = 50):
    """Fetch message history for *room_name* (max 200)."""
    limit = max(1, min(limit, 200))
    messages = await get_history(room_name, limit)
    logger.info(
        "[%s] REST  GET /rooms/%s/history  limit=%d  returned=%d",
        datetime.utcnow().isoformat(),
        room_name,
        limit,
        len(messages),
    )
    return messages


# ─── WebSocket endpoint ───────────────────────────────────────────────────────

@app.websocket("/ws/{room}/{username}")
async def websocket_endpoint(websocket: WebSocket, room: str, username: str) -> None:
    await websocket.accept()

    client = ClientInfo(
        websocket=websocket,
        username=username,
        room=room,
    )

    logger.info(
        "[%s] WS CONNECT  %s → room='%s'  remote=%s",
        datetime.utcnow().isoformat(),
        username,
        room,
        websocket.client,
    )

    # Ensure room exists
    await room_manager.create_room(room)
    await persist_room(room)
    await room_manager.join_room(room, client)

    # ── Send message history to the newly connected client ───────────────────
    try:
        history = await get_history(room, limit=20)
        for msg in history:
            await websocket.send_json(
                {
                    "type": msg.get("type", "message"),
                    "username": msg["username"],
                    "room": msg["room"],
                    "message": msg["message"],
                    "timestamp": msg["timestamp"],
                }
            )
    except Exception as exc:
        logger.error(
            "[%s] Error sending history to %s: %s",
            datetime.utcnow().isoformat(),
            username,
            exc,
        )

    # ── Broadcast join system message ─────────────────────────────────────────
    join_ts = datetime.utcnow().isoformat()
    join_payload = {
        "type": "system",
        "username": username,
        "room": room,
        "message": f"{username} joined the room",
        "timestamp": join_ts,
    }
    await room_manager.broadcast(room, join_payload)
    await save_message(room, username, f"{username} joined the room", join_ts, "system")

    # ── Start per-client heartbeat task ───────────────────────────────────────
    hb_task = asyncio.create_task(_heartbeat(client, room))

    # ── Main receive loop ──────────────────────────────────────────────────────
    try:
        while True:
            try:
                raw = await asyncio.wait_for(
                    websocket.receive_text(),
                    timeout=float(PING_INTERVAL + PONG_TIMEOUT + 5),
                )
            except asyncio.TimeoutError:
                # Heartbeat handles disconnection; just continue waiting
                continue

            # Parse JSON
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                logger.warning(
                    "[%s] Invalid JSON from %s", datetime.utcnow().isoformat(), username
                )
                continue

            msg_type = data.get("type", "message")

            # Pong response from client
            if msg_type == "pong":
                client.last_pong = datetime.utcnow()
                logger.debug("[%s] PONG from %s", datetime.utcnow().isoformat(), username)
                continue

            # Regular chat message
            if msg_type == "message":
                text = str(data.get("message", "")).strip()
                if not text:
                    continue

                # Rate-limit check
                client_key = f"{username}:{room}"
                if not await rate_limiter.is_allowed(client_key):
                    await websocket.send_json(
                        {
                            "type": "rate_limit_warning",
                            "username": "system",
                            "room": room,
                            "message": "Slow down! You can only send 10 messages per minute.",
                            "timestamp": datetime.utcnow().isoformat(),
                        }
                    )
                    logger.warning(
                        "[%s] RATE-LIMIT  %s in '%s'",
                        datetime.utcnow().isoformat(),
                        username,
                        room,
                    )
                    continue

                # Broadcast and persist
                ts = datetime.utcnow().isoformat()
                payload = {
                    "type": "message",
                    "username": username,
                    "room": room,
                    "message": text,
                    "timestamp": ts,
                }
                await room_manager.broadcast(room, payload)
                await save_message(room, username, text, ts, "message")

                logger.info(
                    "[%s] MSG  %s@%s: %.80s",
                    datetime.utcnow().isoformat(),
                    username,
                    room,
                    text,
                )

    except WebSocketDisconnect:
        logger.info(
            "[%s] WS DISCONNECT (normal)  %s from '%s'",
            datetime.utcnow().isoformat(),
            username,
            room,
        )
    except Exception as exc:
        logger.error(
            "[%s] WS ERROR  %s in '%s': %s",
            datetime.utcnow().isoformat(),
            username,
            room,
            exc,
        )
    finally:
        hb_task.cancel()
        await _cleanup(client, room)


# ─── Heartbeat ────────────────────────────────────────────────────────────────

async def _heartbeat(client: ClientInfo, room: str) -> None:
    """Ping every PING_INTERVAL seconds; close connection if no pong within PONG_TIMEOUT."""
    while True:
        try:
            await asyncio.sleep(PING_INTERVAL)

            ping_sent_at = datetime.utcnow()
            try:
                await client.websocket.send_json(
                    {
                        "type": "ping",
                        "message": "ping",
                        "timestamp": ping_sent_at.isoformat(),
                    }
                )
                logger.debug(
                    "[%s] PING → %s", ping_sent_at.isoformat(), client.username
                )
            except Exception as exc:
                logger.warning(
                    "[%s] Cannot ping %s: %s — closing",
                    datetime.utcnow().isoformat(),
                    client.username,
                    exc,
                )
                break

            # Wait up to PONG_TIMEOUT seconds for the client to reply
            for _ in range(PONG_TIMEOUT):
                await asyncio.sleep(1)
                if client.last_pong >= ping_sent_at:
                    break  # pong received in time
            else:
                # Timed out
                logger.warning(
                    "[%s] Heartbeat timeout — disconnecting %s",
                    datetime.utcnow().isoformat(),
                    client.username,
                )
                try:
                    await client.websocket.close(code=1001, reason="Heartbeat timeout")
                except Exception:
                    pass
                break

        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.error(
                "[%s] Heartbeat error for %s: %s",
                datetime.utcnow().isoformat(),
                client.username,
                exc,
            )
            break


# ─── Cleanup ──────────────────────────────────────────────────────────────────

async def _cleanup(client: ClientInfo, room: str) -> None:
    """Remove client from room and broadcast a system leave message."""
    await room_manager.leave_room(room, client)
    await rate_limiter.remove_client(f"{client.username}:{room}")

    leave_ts = datetime.utcnow().isoformat()
    leave_payload = {
        "type": "system",
        "username": client.username,
        "room": room,
        "message": f"{client.username} left the room",
        "timestamp": leave_ts,
    }
    await room_manager.broadcast(room, leave_payload)
    await save_message(
        room, client.username, f"{client.username} left the room", leave_ts, "system"
    )

    logger.info(
        "[%s] CLEANUP  %s removed from '%s'",
        datetime.utcnow().isoformat(),
        client.username,
        room,
    )


# ─── Static files (client/) ───────────────────────────────────────────────────
# Mounted LAST so every API route and WebSocket above takes priority.
import os as _os
_client_dir = _os.path.join(_os.path.dirname(_os.path.dirname(__file__)), "client")
app.mount("/", StaticFiles(directory=_client_dir, html=True), name="static")
