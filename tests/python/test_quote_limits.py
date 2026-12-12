"""Exercise actual request paths with a deterministic rolling clock."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from futu_opend_nt import limits
from futu_opend_nt.providers import FutuInstrumentProvider
from tests.python.test_data_live import IID, Harness
from tests.python.test_data_requests import collect, request_for
from tests.python.test_shared_quotes import peer


@pytest.fixture
def h():
    harness = Harness()
    harness.rust.is_connected.return_value = True
    harness.rust.connection_generation.return_value = 1
    yield harness
    harness.run(harness.loop.shutdown_default_executor())
    harness.loop.close()


@pytest.fixture
def timer(monkeypatch):
    timer = SimpleNamespace(now=0.0, delays=[])

    async def advance(seconds):
        timer.delays.append(seconds)
        timer.now += seconds

    monkeypatch.setattr(limits, "monotonic", lambda: timer.now)
    monkeypatch.setattr(limits, "asyncio", SimpleNamespace(sleep=advance))
    return timer


DATA = [
    ("quotes", "quote_ticks", "snapshot_limit", "get_security_snapshot"),
    ("bars", "bars", "history_limit", "get_history_kl"),
]


@pytest.mark.parametrize("kind,method,budget,rpc", DATA)
def test_quote_limit_counts_calls_not_rows_and_is_shared_by_consumers(h, timer, kind, method, budget, rpc):
    first, second = h.client, peer(h)
    gateway = getattr(h.rust, rpc)
    gateway.return_value = []
    for client in first, second:
        client._handle_quote_ticks = client._handle_bars = MagicMock()
    for n in range(60):
        client = first if n % 2 else second
        h.run(getattr(client, "_request_" + method)(request_for(h, kind, limit=4000)))
    assert not timer.delays
    timer.now = 3
    other = first._conn.snapshot_limit if kind == "bars" else first._conn.history_limit
    assert other.reserve_or_delay() == 0
    h.run(getattr(second, "_request_" + method)(request_for(h, kind)))
    assert timer.delays == [27] and gateway.call_count == 61
    assert getattr(second._conn, budget) is getattr(first._conn, budget)


@pytest.mark.parametrize("kind,method,budget,rpc", DATA)
@pytest.mark.parametrize("change", ["retire", "reconnect", "offline"])
def test_waiters_recheck_connection_and_owner_before_spending_gateway_quota(h, kind, method, budget, rpc, change):
    async def change_session():
        if change == "retire":
            h.client._quote_owner = object()
        elif change == "reconnect":
            h.rust.connection_generation.return_value = 2
        else:
            h.rust.is_connected.return_value = False

    getattr(h.client._conn, budget).acquire = change_session
    result = collect(h, method, request_for(h, kind))
    assert result.params["futu_error"] == "query_failed" and not result.data
    getattr(h.rust, rpc).assert_not_called()


PROVIDERS = [
    ("load_plate_async", (1, "BK1001"), "get_plate_security", "plate_security", 10),
    ("load_option_chain_async", (IID, "2026-06-01", "2026-06-30"), "get_option_chain", "option_chain", 10),
    ("get_option_expirations_async", (IID,), "get_option_expiration_date", "option_expiration", 60),
]


@pytest.mark.parametrize("method,args,rpc,name,limit", PROVIDERS)
def test_independent_rolling_limits_shared_between_instrument_providers(h, timer, method, args, rpc, name, limit):
    windows = h.client._conn.instrument_limits
    first, second = (FutuInstrumentProvider(h.rust, limits=windows) for _ in range(2))
    gateway = getattr(h.rust, rpc)
    gateway.return_value = []
    for _ in range(limit):
        assert h.run(getattr(first, method)(*args)) == []
    assert not timer.delays
    timer.now = 9
    for other in ("plate_security", "option_chain", "option_expiration", "stock_filter"):
        if other != name:
            assert getattr(windows, other).reserve_or_delay() == 0
    assert h.run(getattr(second, method)(*args)) == []
    assert timer.delays == [21] and gateway.call_count == limit + 1


@pytest.mark.parametrize("method,args,rpc,name,limit", PROVIDERS)
def test_instrument_wait_does_not_send_on_a_replacement_connection(h, method, args, rpc, name, limit):
    provider = h.client._instrument_provider

    def reconnect():
        h.rust.connection_generation.return_value = 2

    getattr(provider._limits, name).acquire = AsyncMock(side_effect=reconnect)
    with pytest.raises(ConnectionError):
        h.run(getattr(provider, method)(*args))
    getattr(h.rust, rpc).assert_not_called()
    assert not provider.list_all()


def test_cancelled_quota_waiter_never_sends_and_does_not_block_a_different_endpoint(h):
    arrived = asyncio.Event()

    async def wait():
        arrived.set()
        await asyncio.Event().wait()

    async def run():
        h.client._conn.history_limit.acquire = wait
        task = asyncio.create_task(h.client._request_bars(request_for(h, "bars")))
        await asyncio.wait_for(arrived.wait(), 2)
        try:
            h.rust.get_security_snapshot.return_value = []
            h.client._handle_quote_ticks = MagicMock()
            await asyncio.wait_for(h.client._request_quote_ticks(request_for(h, "quotes")), 2)
            h.rust.get_security_snapshot.assert_called_once()
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    h.run(run())
    h.rust.get_history_kl.assert_not_called()
