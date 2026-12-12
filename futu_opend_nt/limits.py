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

    def reserve_or_delay(self) -> float:
        """Reserve one call now or return the delay before another attempt."""
        now = monotonic()
        while self._calls and now - self._calls[0] >= 30:
            self._calls.popleft()
        # The event loop cannot interleave checks and reservations here.
        if len(self._calls) < self._limit:
            self._calls.append(now)
            return 0.0
        return 30 - (now - self._calls[0])

    async def acquire(self) -> None:
        while delay := self.reserve_or_delay():
            await asyncio.sleep(delay)


class InstrumentRequestLimits:
    """Independent endpoint budgets shared by providers on one connection."""

    def __init__(self) -> None:
        self.stock_filter = RequestWindow(10)
        self.plate_security = RequestWindow(10)
        self.option_chain = RequestWindow(10)
        self.option_expiration = RequestWindow(60)
