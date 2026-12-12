"""Rolling OpenD request limits shared within an event loop."""

import asyncio
from collections import deque
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from math import isfinite
from threading import Event
from time import monotonic
from weakref import ref


class RequestWindow:
    """Reserve at most limit calls per rolling 30 seconds, without holding a socket lock."""

    def __init__(self, limit: int) -> None:
        if limit < 1:
            raise ValueError("request limit must be positive")
        self._limit = limit
        self._calls: deque[float] = deque()

    def delay(self, now: float) -> float:
        while self._calls and now - self._calls[0] >= 30:
            self._calls.popleft()
        return 30 - (now - self._calls[0]) if len(self._calls) >= self._limit else 0.0

    def reserve_or_delay(self) -> float:
        """Reserve one call now or return the delay before another attempt."""
        now = monotonic()
        # The event loop cannot interleave checks and reservations here.
        delay = self.delay(now)
        if not delay:
            self._calls.append(now)
        return delay

    async def acquire(self) -> None:
        while delay := self.reserve_or_delay():
            await asyncio.sleep(delay)


class CommandWindow:
    """Space a burst, but never keep an order for the next 30-second window."""

    def __init__(self, limit: int, interval: float) -> None:
        self._budget = RequestWindow(limit)
        self._interval = interval
        self._next = 0.0
        # A contended asyncio lock references its loop. Keep it only for the
        # life of its waiters so the shared per-loop limits can be collected.
        self._queue: ref[asyncio.Lock] | None = None

    @asynccontextmanager
    async def slot(self, timeout: float) -> AsyncIterator[None]:
        """Hold through worker startup, never through a network round trip."""
        if not isfinite(timeout) or timeout <= 0:
            raise ValueError("Invalid dispatch timeout")
        deadline = monotonic() + timeout
        lock = self._queue() if self._queue is not None else None
        if lock is None:
            lock = asyncio.Lock()
            self._queue = ref(lock)
        try:
            await asyncio.wait_for(lock.acquire(), timeout)
        except TimeoutError as exc:
            raise ValueError("OpenD command exceeded the local dispatch deadline") from exc
        try:
            while True:
                now = monotonic()
                if max(now, self._next) >= deadline:
                    raise ValueError("OpenD command would exceed the local dispatch deadline")
                if now >= self._next:
                    break
                await asyncio.sleep(self._next - now)
            if self._budget.delay(now):
                raise ValueError("OpenD command rate limit reached for this account")
            yield
            # Commit only after a worker actually became available. The queue
            # lock protects the budget between the check and this reservation.
            self._budget.reserve_or_delay()
            self._next = monotonic() + self._interval
        finally:
            lock.release()

    async def dispatch[T](self, timeout: float, prepare: Callable[[], Callable[[], T]]) -> T:
        """Validate on the loop once a worker is ready for the write."""
        loop = asyncio.get_running_loop()
        deadline = monotonic() + timeout
        waiting = asyncio.Event()
        release = Event()
        operation: Callable[[], T] | None = None

        def send() -> T:
            loop.call_soon_threadsafe(waiting.set)
            if not release.wait(max(0.0, deadline - monotonic())) or operation is None or monotonic() >= deadline:
                raise ValueError("OpenD command expired before dispatch")
            return operation()

        async with self.slot(timeout):
            worker = loop.run_in_executor(None, send)
            try:
                try:
                    await asyncio.wait_for(waiting.wait(), deadline - monotonic())
                except TimeoutError as exc:
                    raise ValueError("No worker available before dispatch deadline") from exc
                if monotonic() >= deadline:
                    raise ValueError("OpenD command expired before dispatch")
                operation = prepare()
            finally:
                if operation is None:
                    # A cancelled asyncio Future alone cannot stop a running thread.
                    worker.cancel()
                    if not worker.cancelled():
                        worker.exception()
                release.set()
        return await worker


class InstrumentRequestLimits:
    """Independent endpoint budgets shared by providers on one connection."""

    def __init__(self) -> None:
        self.stock_filter = RequestWindow(10)
        self.plate_security = RequestWindow(10)
        self.option_chain = RequestWindow(10)
        self.option_expiration = RequestWindow(60)
        self.future_info = RequestWindow(30)
