"""
RoomManager — manages per-room client sets with asyncio.Lock.

Key guarantees
--------------
* All mutations to ``_rooms`` are serialised through ``_lock``.
* Broadcasts use asyncio.gather() for true concurrency.
* Dead clients (send failures) are removed inline after each broadcast.
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Dict, List, Optional, Set

from fastapi import WebSocket

logger = logging.getLogger("nexchat.rooms")


# ─── Client dataclass ─────────────────────────────────────────────────────────

@dataclass
class ClientInfo:
    """Represents a single active WebSocket connection."""
    websocket: WebSocket
    username: str
    room: str
    connected_at: datetime = field(default_factory=datetime.utcnow)
    last_pong: datetime = field(default_factory=datetime.utcnow)

    def __hash__(self) -> int:          # needed for set membership
        return id(self)

    def __eq__(self, other: object) -> bool:
        return self is other


# ─── RoomManager ──────────────────────────────────────────────────────────────

class RoomManager:
    """Thread-safe room/client registry."""

    def __init__(self) -> None:
        self._rooms: Dict[str, Set[ClientInfo]] = {}
        self._lock = asyncio.Lock()

    # ── Room lifecycle ───────────────────────────────────────────────────────

    async def create_room(self, room: str) -> None:
        """Ensure a room exists (no-op if already created)."""
        async with self._lock:
            if room not in self._rooms:
                self._rooms[room] = set()
                logger.info(
                    "[%s] Room '%s' created",
                    datetime.utcnow().isoformat(),
                    room,
                )

    async def room_exists(self, room: str) -> bool:
        async with self._lock:
            return room in self._rooms

    async def get_all_rooms(self) -> Dict[str, int]:
        """Return {room_name: user_count} snapshot."""
        async with self._lock:
            return {name: len(clients) for name, clients in self._rooms.items()}

    # ── Client lifecycle ─────────────────────────────────────────────────────

    async def join_room(self, room: str, client: ClientInfo) -> None:
        """Add *client* to *room* (creates room if absent)."""
        async with self._lock:
            if room not in self._rooms:
                self._rooms[room] = set()
            self._rooms[room].add(client)
        logger.info(
            "[%s] CONNECT  %s → '%s'  (room size: %d)",
            datetime.utcnow().isoformat(),
            client.username,
            room,
            len(self._rooms[room]),
        )

    async def leave_room(self, room: str, client: ClientInfo) -> None:
        """Remove *client* from *room*; prunes empty rooms."""
        async with self._lock:
            if room in self._rooms:
                self._rooms[room].discard(client)
                remaining = len(self._rooms[room])
                if not self._rooms[room]:
                    del self._rooms[room]
            else:
                remaining = 0
        logger.info(
            "[%s] DISCONNECT %s ← '%s'  (room size: %d)",
            datetime.utcnow().isoformat(),
            client.username,
            room,
            remaining,
        )

    async def get_room_clients(self, room: str) -> List[ClientInfo]:
        """Snapshot of current clients in *room*."""
        async with self._lock:
            return list(self._rooms.get(room, set()))

    # ── Broadcasting ─────────────────────────────────────────────────────────

    async def broadcast(
        self,
        room: str,
        message: dict,
        exclude: Optional[ClientInfo] = None,
    ) -> None:
        """Send *message* to all clients in *room* concurrently.

        Clients that fail to receive the message are identified as dead and
        removed from the room after the gather completes.
        """
        async with self._lock:
            targets = list(self._rooms.get(room, set()))

        dead: List[ClientInfo] = []

        async def _send(client: ClientInfo) -> None:
            if client is exclude:
                return
            try:
                await client.websocket.send_json(message)
            except Exception as exc:
                logger.warning(
                    "[%s] Dead client detected — %s: %s",
                    datetime.utcnow().isoformat(),
                    client.username,
                    exc,
                )
                dead.append(client)

        await asyncio.gather(*(_send(c) for c in targets), return_exceptions=True)

        # Prune dead clients
        if dead:
            async with self._lock:
                room_set = self._rooms.get(room, set())
                for d in dead:
                    room_set.discard(d)
