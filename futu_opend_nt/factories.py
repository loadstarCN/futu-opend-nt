"""Factory classes for Futu OpenD adapter."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any
from weakref import WeakValueDictionary

from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.live.factories import LiveDataClientFactory, LiveExecClientFactory

from futu_opend_nt.config import FutuDataClientConfig, FutuExecClientConfig
from futu_opend_nt.connection import FutuConnectionManager
from futu_opend_nt.data import FutuLiveDataClient
from futu_opend_nt.execution import FutuLiveExecutionClient
from futu_opend_nt.providers import FutuInstrumentProvider

# Preserve the endpoint-only cache for users of the legacy helper.
_shared_clients: dict[tuple[str, int], Any] = {}

# A node owns its connection. Do not retain a retired node's push channels or
# share asyncio locks, encryption settings or request timeouts across nodes.
_ManagerKey = tuple[asyncio.AbstractEventLoop, str, int, str, int, str | None, float]
_shared_managers: WeakValueDictionary[_ManagerKey, FutuConnectionManager] = WeakValueDictionary()

# Kept for backwards compatibility with callers that used the raw lock.
_shared_locks: dict[tuple[str, int], asyncio.Lock] = {}


def _get_shared_client(host: str, port: int) -> Any:
    """Get or create a shared PyFutuClient for the given host:port."""
    key = (host, port)
    if key not in _shared_clients:
        from futu_opend_nt._rust import PyFutuClient

        _shared_clients[key] = PyFutuClient()
    return _shared_clients[key]


def _get_shared_lock(host: str, port: int) -> asyncio.Lock:
    """Get or create a shared asyncio.Lock for the given host:port."""
    key = (host, port)
    if key not in _shared_locks:
        _shared_locks[key] = asyncio.Lock()
    return _shared_locks[key]


def _get_shared_manager(
    config: FutuDataClientConfig | FutuExecClientConfig,
    loop: asyncio.AbstractEventLoop,
) -> FutuConnectionManager:
    """Only identical transport configurations on the same loop share a connection."""
    key_path = str(Path(config.rsa_key_path).resolve()) if config.rsa_key_path is not None else None
    key = (loop, config.host, config.port, config.client_id, config.client_ver, key_path, config.request_timeout)
    manager = _shared_managers.get(key)
    if manager is None:
        try:
            from futu_opend_nt._rust import PyFutuClient
        except ImportError:
            raise ImportError(
                "Failed to import futu_opend_nt._rust. "
                "Make sure the Rust extension is built with 'maturin develop'."
            )
        manager = FutuConnectionManager(
            client=PyFutuClient(),
            host=config.host,
            port=config.port,
            client_id=config.client_id,
            client_ver=config.client_ver,
            rsa_key_path=key_path,
            request_timeout=config.request_timeout,
        )
        _shared_managers[key] = manager
    return manager


class FutuLiveDataClientFactory(LiveDataClientFactory):
    """Factory for creating Futu live data clients."""

    @staticmethod
    def create(  # type: ignore[override]
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: FutuDataClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> FutuLiveDataClient:
        """Create a new Futu live data client."""
        manager = _get_shared_manager(config, loop)

        provider = FutuInstrumentProvider(
            client=manager.client,
            config=config.instrument_provider,
            stock_filter_limit=manager.stock_filter_limit,
        )

        return FutuLiveDataClient(
            loop=loop,
            client=manager.client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=provider,
            config=config,
            connection=manager,
        )


class FutuLiveExecClientFactory(LiveExecClientFactory):
    """Factory for creating Futu live execution clients."""

    @staticmethod
    def create(  # type: ignore[override]
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: FutuExecClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> FutuLiveExecutionClient:
        """Create a new Futu live execution client."""
        manager = _get_shared_manager(config, loop)

        provider = FutuInstrumentProvider(
            client=manager.client,
            config=config.instrument_provider,
            stock_filter_limit=manager.stock_filter_limit,
        )

        return FutuLiveExecutionClient(
            loop=loop,
            client=manager.client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=provider,
            config=config,
            connection=manager,
        )
