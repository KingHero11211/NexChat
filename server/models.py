"""
Pydantic schemas and enums for NexChat.
"""
from __future__ import annotations

from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field


class MessageType(str, Enum):
    """All message types exchanged over WebSocket or REST."""
    message = "message"
    system = "system"
    rate_limit_warning = "rate_limit_warning"
    ping = "ping"
    pong = "pong"
    history = "history"


# ─── REST schemas ─────────────────────────────────────────────────────────────

class RoomCreate(BaseModel):
    """Payload for POST /rooms."""
    name: str = Field(..., min_length=1, max_length=64, description="Room name")


class RoomInfo(BaseModel):
    """Room metadata returned by GET /rooms."""
    name: str
    user_count: int


# ─── WebSocket message schemas ────────────────────────────────────────────────

class MessageOut(BaseModel):
    """Canonical shape of every message sent to clients."""
    type: MessageType
    username: Optional[str] = None
    room: Optional[str] = None
    message: str
    timestamp: str
