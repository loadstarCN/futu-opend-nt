"""Rolling OpenD request limits shared within an event loop."""

import asyncio
from collections import deque
from time import monotonic


class RequestWindow:
    """Reserve at most limit calls per rolling 30 seconds, without holding a socket lock."""

    def __init__(self, limit: int) -> None:
        if limit < 1:
            raise ValueError("request limit must be positive")
        self._limit = limit
        self._calls: deque[float] = deque()

    async def acquire(self) -> None:
        while True:
            now = monotonic()
            while self._calls and now - self._calls[0] >= 30:
                self._calls.popleft()
            # The event loop cannot interleave checks and reservations here.
            if len(self._calls) < self._limit:
                self._calls.append(now)
                return
            await asyncio.sleep(30 - (now - self._calls[0]))
