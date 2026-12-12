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
from collections.abc import Callable
from contextlib import suppress
from functools import partial
from typing import Any


async def _lifecycle_call[T](operation: Callable[[], T], rollback: Callable[[T], None] | None = None) -> T:
    """Settle a blocking ownership change before propagating cancellation.

    Cancelling to_thread() cannot stop an already running worker. Keep the
    calling manager's lock until that worker settles and undo unclaimed state.
    """
    worker = asyncio.create_task(asyncio.to_thread(operation))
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

    async def release(self) -> None:
        """Unregister a consumer; disconnect when the last one leaves."""
        async with self._lock:
            self._refcount = max(0, self._refcount - 1)
            if self._refcount == 0:
                with suppress(Exception):
                    await _lifecycle_call(self.client.disconnect)

    async def force_disconnect(self) -> None:
        """Tear the link down regardless of consumers (used before a reconnect)."""
        async with self._lock:
            with suppress(Exception):
                await _lifecycle_call(self.client.disconnect)
