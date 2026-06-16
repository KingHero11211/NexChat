"""
Sliding-window rate limiter — 10 messages per 60 seconds per client.
Thread-safe via asyncio.Lock().
"""
from __future__ import annotations

import asyncio
from collections import deque
from datetime import datetime, timedelta
from typing import Dict


class RateLimiter:
    """Per-client sliding-window rate limiter.

    Args:
        max_messages: Maximum messages allowed in the time window.
        window_seconds: Width of the sliding window in seconds.
    """

    def __init__(self, max_messages: int = 10, window_seconds: int = 60) -> None:
        self.max_messages = max_messages
        self.window = timedelta(seconds=window_seconds)
        self._timestamps: Dict[str, deque[datetime]] = {}
        self._lock = asyncio.Lock()

    async def is_allowed(self, client_id: str) -> bool:
        """Return True if the client may send a message, False if rate-limited."""
        async with self._lock:
            now = datetime.utcnow()
            window_start = now - self.window

            if client_id not in self._timestamps:
                self._timestamps[client_id] = deque()

            ts_queue = self._timestamps[client_id]

            # Purge timestamps that have fallen outside the window
            while ts_queue and ts_queue[0] < window_start:
                ts_queue.popleft()

            if len(ts_queue) >= self.max_messages:
                return False

            ts_queue.append(now)
            return True

    async def remove_client(self, client_id: str) -> None:
        """Clean up state for a disconnected client."""
        async with self._lock:
            self._timestamps.pop(client_id, None)
