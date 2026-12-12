"""Shared OpenD connection management.

A data client and an execution client pointed at the same OpenD share one
``PyFutuClient`` (one TCP connection).  ``FutuConnectionManager`` serialises
connect/disconnect across the two consumers, reference-counts them so the
first ``release()`` does not tear the link down under the other, and exposes
the connection *generation* so each consumer can notice a reconnect that the
other one triggered and restore its own subscriptions.
"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from functools import partial
from typing import Any

from futu_opend_nt.limits import InstrumentRequestLimits, RequestWindow

_LOG = logging.getLogger(__name__)
# OpenD rejects removal within the first minute. Bound retries even if a
# gateway keeps denying the request for a different reason.
_UNSUBSCRIBE_RETRY = 60.0
type QuoteKey = tuple[int, str, int]


@dataclass(slots=True)
class _QuoteStream:
    options: dict[str, int]
    owners: set[object]
    cleanup: asyncio.Task[None] | None = None


def outcome_unknown(error: BaseException) -> bool:
    """Distinguish missing confirmations from explicit broker rejections."""
    if isinstance(error, (ConnectionError, TimeoutError)):
        return True
    marker = getattr(error, "outcome_unknown", None)
    if isinstance(marker, bool):
        return marker
    if isinstance(error, ValueError):
        return False
    # Older extensions wrapped transport failures and gateway codes in
    # RuntimeError. Prefer an explicit retType over the free-text message.
    message = str(error).lower()
    code = re.match(r"(?:subscribe|place order|modify order) failed: server error \(rettype=(-?\d{1,10})\)", message)
    if code:
        return int(code[1]) not in (0, -1, -500)
    return any(
        hint in message for hint in ("timed out", "timeout", "connection error:", "decode error:")
    )


async def _lifecycle_call[T](operation: Callable[[], T], rollback: Callable[[T], None] | None = None) -> T:
    """Settle a blocking ownership change before propagating cancellation.

    Cancelling to_thread() cannot stop an already running worker. Keep the
    calling manager's lock until that worker settles and undo unclaimed state.
    """
    return await settle_task(asyncio.create_task(asyncio.to_thread(operation)), rollback)


async def settle_task[T](worker: asyncio.Task[T], rollback: Callable[[T], None] | None = None) -> T:
    """Finish the ownership change even when its caller is cancelled."""
    cancelled = None
    while not worker.done():
        try:
            await asyncio.shield(worker)
        except asyncio.CancelledError as exc:
            cancelled = exc
        except Exception:
            break  # worker.result() propagates the original exception below
    if cancelled is not None:
        if not worker.cancelled() and worker.exception() is None and rollback is not None:
            with suppress(Exception):
                await _lifecycle_call(partial(rollback, worker.result()))
        raise cancelled
    return worker.result()


class FutuConnectionManager:
    """Reference-counted owner of a shared ``PyFutuClient``.

    Parameters
    ----------
    client : Any
        The Rust ``PyFutuClient`` instance.
    host, port, client_id, client_ver
        OpenD connection parameters.
    rsa_key_path : str | None
        Optional RSA private key for the encrypted transport.
    request_timeout : float
        Deadline in seconds for writing a request and receiving its reply.
    """

    def __init__(
        self,
        client: Any,
        host: str,
        port: int,
        client_id: str = "futu_opend_nt",
        client_ver: int = 100,
        rsa_key_path: str | None = None,
        request_timeout: float = 15.0,
    ) -> None:
        self.client = client
        self.host = host
        self.port = port
        self.client_id = client_id
        self.client_ver = client_ver
        self.rsa_key_path = rsa_key_path
        self.request_timeout = request_timeout
        self._lock = asyncio.Lock()
        self._refcount = 0
        self._quote_generation = -1
        self._quotes: dict[QuoteKey, _QuoteStream] = {}
        self._retire_lock = asyncio.Lock()
        self.market_state_limit = RequestWindow(10)
        self.trading_days_limit = RequestWindow(30)
        self.snapshot_limit = RequestWindow(60)
        self.history_limit = RequestWindow(60)
        self.instrument_limits = InstrumentRequestLimits()

    @property
    def refcount(self) -> int:
        return self._refcount

    @property
    def is_connected(self) -> bool:
        try:
            return bool(self.client.is_connected())
        except Exception:
            return False

    @property
    def generation(self) -> int:
        """Number of successful connects so far (changes on every reconnect)."""
        try:
            return int(self.client.connection_generation())
        except Exception:
            return 0

    def _check_encryption(self) -> None:
        if self.rsa_key_path is not None and self.client.is_encrypted() is not True:
            raise ConnectionError("OpenD encryption was requested but not established")

    def _connect_blocking(self) -> None:
        kwargs: dict[str, Any] = {}
        # Older/mocked clients may not accept the optional keyword arguments.
        if self.rsa_key_path is not None:
            kwargs["rsa_key_path"] = self.rsa_key_path
        if self.request_timeout is not None:
            kwargs["request_timeout_secs"] = max(1, int(round(self.request_timeout)))
        try:
            self.client.connect(self.host, self.port, self.client_id, self.client_ver, **kwargs)
        except TypeError as exc:
            # Legacy clients without optional timeout support may be retried
            # only if the caller requested a plaintext connection.
            if self.rsa_key_path is not None or "unexpected keyword" not in str(exc):
                raise
            self.client.connect(self.host, self.port, self.client_id, self.client_ver)
        try:
            if not self.is_connected:
                raise ConnectionError("OpenD disconnected during initialization")
            self._check_encryption()
        except Exception:
            self.client.disconnect()
            raise

    async def _connect_locked(self) -> bool:
        if self.is_connected:
            self._check_encryption()
            return False
        self._clear_quotes()
        rollback = None if self._refcount else lambda _: self.client.disconnect()
        await _lifecycle_call(self._connect_blocking, rollback)
        return True

    async def ensure_connected(self) -> bool:
        """Connect if the link is down.  Returns True when a new connection was made."""
        async with self._lock:
            return await self._connect_locked()

    async def acquire(self) -> bool:
        """Register a consumer and make sure the link is up.

        The consumer is only counted when the link is up afterwards, so a
        failed connect does not leave a phantom reference behind.
        """
        async with self._lock:
            created = await self._connect_locked()
            self._refcount += 1
            return created

    async def start_push(self, proto_ids: list[int]) -> int:
        """Register a consumer, releasing any channel left behind by a cancelled task."""
        return await _lifecycle_call(
            partial(self.client.start_push, proto_ids), getattr(self.client, "stop_push", None),
        )

    def _clear_quotes(self) -> None:
        for stream in self._quotes.values():
            if stream.cleanup is not None:
                stream.cleanup.cancel()
        self._quotes.clear()
        self._quote_generation = -1

    async def _wire_quote(self, key: QuoteKey, options: dict[str, int] | None) -> None:
        market, code, sub_type = key
        await asyncio.to_thread(
            self.client.subscribe, [(market, code)], [sub_type], options is not None, **(options or {}),
        )

    def owns_quote(self, owner: object | None, key: QuoteKey) -> bool:
        """Push channels receive all securities, including other clients' sessions."""
        stream = self._quotes.get(key)
        return stream is not None and owner in stream.owners

    def _subscribed_on_socket(self, key: QuoteKey) -> bool:
        """After an ambiguous ACK, only trust an exact match on this connection."""
        market, code, sub_type = key
        info = self.client.get_sub_info(False)
        return any(
            (security["market"], security["code"]) == (market, code)
            for conn in info["conn_sub_info_list"] if conn["is_own_conn_data"] is True
            for sub in conn["sub_info_list"] if sub["sub_type"] == sub_type
            for security in sub["security_list"]
        )

    async def _retire_quote(
        self, key: QuoteKey, stream: _QuoteStream, delay: float, *, verify: bool = False,
    ) -> None:
        """Retry until released, reclaimed or invalidated by a new connection."""
        while True:
            if delay:
                await asyncio.sleep(delay)
            # Queue at most one cleanup ahead of foreground connection work.
            async with self._retire_lock, self._lock:
                if self._quotes.get(key) is not stream or stream.owners:
                    return
                if self.is_connected and self.generation == self._quote_generation:
                    try:
                        active = not verify or await asyncio.to_thread(self._subscribed_on_socket, key)
                        if active and self.is_connected and self.generation == self._quote_generation:
                            await self._wire_quote(key, None)
                    except Exception as exc:
                        verify = verify or outcome_unknown(exc)
                        _LOG.warning("OpenD subscription cleanup failed for %s, retrying in %ss", key, _UNSUBSCRIBE_RETRY)
                        delay = _UNSUBSCRIBE_RETRY
                        continue
                del self._quotes[key]
                return

    async def change_quote(
        self, owner: object, generation: int, key: QuoteKey, options: dict[str, int] | None,
    ) -> None:
        """Share one physical subscription. None releases the caller's claim."""
        async with self._lock:
            if generation != self.generation:
                return
            if generation != self._quote_generation:
                self._clear_quotes()
                self._quote_generation = generation
            stream = self._quotes.get(key)
            if options is not None:
                if stream is not None and stream.owners:
                    if options != stream.options:
                        raise ValueError("Conflicting quote session or adjustment on a shared OpenD connection")
                    stream.owners.add(owner)
                    return
                # A previous removal may have succeeded without its ACK. Ask
                # OpenD again before cancelling the old cleanup.
                # An initial push can precede the ACK. Reserve only for this
                # consumer until OpenD confirms the requested session.
                self._quotes[key] = _QuoteStream(options, {owner})
                try:
                    await self._wire_quote(key, options)
                except (Exception, asyncio.CancelledError) as exc:
                    if stream is not None:
                        self._quotes[key] = stream
                    elif outcome_unknown(exc) and self.is_connected and self.generation == generation:
                        # The server may have accepted a request whose ACK was
                        # lost. Drop local delivery now, but keep a cleanup
                        # claim until the minimum subscription time has passed.
                        pending = self._quotes[key]
                        pending.owners.clear()
                        pending.cleanup = asyncio.create_task(
                            self._retire_quote(key, pending, _UNSUBSCRIBE_RETRY, verify=True),
                        )
                    else:
                        del self._quotes[key]
                    raise
                if stream is not None and stream.cleanup is not None:
                    stream.cleanup.cancel()
                return
            if stream is None or owner not in stream.owners:
                return
            stream.owners.remove(owner)
            if stream.owners:
                return
            try:
                await self._wire_quote(key, None)
            except Exception as exc:
                stream.cleanup = asyncio.create_task(
                    self._retire_quote(key, stream, _UNSUBSCRIBE_RETRY, verify=outcome_unknown(exc)),
                )
                raise
            del self._quotes[key]

    async def release(self, *, quote_owner: object | None = None) -> None:
        """Unregister a consumer; disconnect when the last one leaves."""
        async with self._lock:
            self._refcount = max(0, self._refcount - 1)
            if self._refcount == 0:
                self._clear_quotes()
                with suppress(Exception):
                    await _lifecycle_call(self.client.disconnect)
            elif quote_owner is not None:
                # Do not make a retiring data client wait for every OpenD reply.
                for key, stream in self._quotes.items():
                    if quote_owner in stream.owners:
                        stream.owners.remove(quote_owner)
                        if not stream.owners:
                            stream.cleanup = asyncio.create_task(self._retire_quote(key, stream, 0))

    async def force_disconnect(self) -> None:
        """Tear the link down regardless of consumers (used before a reconnect)."""
        async with self._lock:
            self._clear_quotes()
            with suppress(Exception):
                await _lifecycle_call(self.client.disconnect)
