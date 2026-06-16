"""
Async SQLite layer using aiosqlite.

Tables
------
messages : Stores all chat and system messages for history retrieval.
rooms    : Tracks created rooms (persists even when empty).
"""
from __future__ import annotations

import logging
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List

import aiosqlite

logger = logging.getLogger("nexchat.database")

# Database file lives next to the server package
DB_PATH = str(Path(__file__).parent.parent / "nexchat.db")


# ─── Schema ───────────────────────────────────────────────────────────────────

_CREATE_MESSAGES = """
CREATE TABLE IF NOT EXISTS messages (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    room         TEXT    NOT NULL,
    username     TEXT    NOT NULL,
    message      TEXT    NOT NULL,
    timestamp    TEXT    NOT NULL,
    message_type TEXT    NOT NULL DEFAULT 'message'
);
"""

_CREATE_ROOMS = """
CREATE TABLE IF NOT EXISTS rooms (
    name       TEXT PRIMARY KEY,
    created_at TEXT NOT NULL
);
"""

_CREATE_IDX_ROOM = """
CREATE INDEX IF NOT EXISTS idx_messages_room ON messages (room);
"""


async def init_db() -> None:
    """Create tables on first run (idempotent)."""
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(_CREATE_MESSAGES)
        await db.execute(_CREATE_ROOMS)
        await db.execute(_CREATE_IDX_ROOM)
        await db.commit()
    logger.info(
        "[%s] Database initialised at %s",
        datetime.utcnow().isoformat(),
        DB_PATH,
    )


# ─── Rooms ────────────────────────────────────────────────────────────────────

async def persist_room(name: str) -> None:
    """Persist a room to the database (INSERT OR IGNORE)."""
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT OR IGNORE INTO rooms (name, created_at) VALUES (?, ?)",
            (name, datetime.utcnow().isoformat()),
        )
        await db.commit()


async def load_persisted_rooms() -> List[str]:
    """Return all room names from the database."""
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT name FROM rooms ORDER BY created_at") as cur:
            rows = await cur.fetchall()
    return [row[0] for row in rows]


# ─── Messages ─────────────────────────────────────────────────────────────────

async def save_message(
    room: str,
    username: str,
    message: str,
    timestamp: str,
    message_type: str = "message",
) -> None:
    """Persist a single message asynchronously."""
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """
            INSERT INTO messages (room, username, message, timestamp, message_type)
            VALUES (?, ?, ?, ?, ?)
            """,
            (room, username, message, timestamp, message_type),
        )
        await db.commit()


async def get_history(room: str, limit: int = 50) -> List[Dict[str, Any]]:
    """Fetch the last *limit* messages for *room*, oldest first."""
    limit = max(1, min(limit, 500))
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(
            """
            SELECT username, room, message, timestamp, message_type AS type
            FROM   messages
            WHERE  room = ?
            ORDER  BY id DESC
            LIMIT  ?
            """,
            (room, limit),
        ) as cur:
            rows = await cur.fetchall()
    # Return chronological order (oldest first)
    return [dict(row) for row in reversed(rows)]
