"""Physical OpenD subscriptions are owned by the socket, not by a single data client."""

import asyncio
from threading import Event
from unittest.mock import AsyncMock, call

import pytest
from nautilus_trader.model.identifiers import InstrumentId

from futu_opend_nt import connection
from futu_opend_nt.config import FutuDataClientConfig
from futu_opend_nt.constants import FUTU_SUB_TYPE_TICKER
from futu_opend_nt.data import FutuLiveDataClient
from tests.python.test_data_live import IID, Harness

SUB = call([(1, "00700")], [FUTU_SUB_TYPE_TICKER], True)
UNSUB = call([(1, "00700")], [FUTU_SUB_TYPE_TICKER], False)


def peer(h, **options):
    return FutuLiveDataClient(
        loop=h.loop,
        client=h.rust,
        msgbus=h.msgbus,
        cache=h.cache,
        clock=h.clock,
        instrument_provider=h.client._instrument_provider,
        config=FutuDataClientConfig(**options),
        connection=h.client._conn,
    )


@pytest.fixture
def h():
    harness = Harness()
    harness.rust.is_connected.return_value = True
    harness.rust.connection_generation.return_value = 1
    yield harness
    harness.run(harness.client._conn.force_disconnect())
    harness.run(harness.loop.shutdown_default_executor())
    harness.loop.close()


def test_concurrent_data_consumers_share_one_physical_stream(h):
    a, b = h.client, peer(h)

    async def run():
        await asyncio.gather(a._subscribe_trade_ticks(IID), b._subscribe_trade_ticks(IID))
        await a._unsubscribe_trade_ticks(IID)
        assert h.rust.subscribe.call_args_list == [SUB]
        assert not a._active_streams
        assert b._active_streams
        await b._unsubscribe_trade_ticks(IID)

    h.run(run())
    assert h.rust.subscribe.call_args_list == [SUB, UNSUB]


def test_new_consumer_cannot_change_session_of_existing_stream(h):
    a, b = h.client, peer(h, us_session="RTH")
    us = InstrumentId.from_str("AAPL.NASDAQ")
    h.run(a._subscribe_trade_ticks(us))
    h.run(b._subscribe_trade_ticks(us))
    assert us not in b._subscribed_trade_ticks
    assert not b._active_streams
    assert h.rust.subscribe.call_count == 1
    h.run(a._unsubscribe_trade_ticks(us))
    h.run(b._subscribe_trade_ticks(us))
    assert us in b._subscribed_trade_ticks
    assert h.rust.subscribe.call_args.kwargs == {"session": 1}


def test_data_detach_releases_only_its_own_demand_while_execution_keeps_socket(h):
    a, b = h.client, peer(h)
    manager = a._conn
    dropped = Event()

    def change(securities, sub_types, is_sub, **kwargs):
        if not is_sub:
            dropped.set()

    async def run():
        h.rust.subscribe.side_effect = change
        for _ in range(3):
            await manager.acquire()
        a._acquired = b._acquired = True
        await a._subscribe_trade_ticks(IID)
        await b._subscribe_trade_ticks(IID)
        await a._disconnect()
        assert not a._active_streams
        assert manager.refcount == 2
        assert h.rust.subscribe.call_args_list == [SUB]
        await b._disconnect()
        assert await asyncio.to_thread(dropped.wait, 2)
        assert manager.refcount == 1
        h.rust.disconnect.assert_not_called()
        assert h.rust.subscribe.call_args_list == [SUB, UNSUB]
        # Same physical connection, same generation. Restoring must still subscribe.
        a._instrument_provider.initialize = AsyncMock()
        a._run_push_loop = AsyncMock()
        a._run_bar_flush_loop = AsyncMock()
        await a._connect()
        assert h.rust.subscribe.call_args_list == [SUB, UNSUB, SUB]
        await manager.release()
        await a._disconnect()
        h.rust.disconnect.assert_called_once()

    h.run(run())


def test_refused_unsubscribe_is_retried_until_confirmed(h, monkeypatch):
    monkeypatch.setattr(connection, "_UNSUBSCRIBE_RETRY", 0.01)
    released = Event()

    def change(securities, sub_types, is_sub, **kwargs):
        if not is_sub:
            if h.rust.subscribe.call_count < 4:
                raise RuntimeError("too early")
            released.set()

    async def run():
        h.rust.subscribe.side_effect = change
        await h.client._subscribe_trade_ticks(IID)
        await h.client._unsubscribe_trade_ticks(IID)
        assert not h.client._active_streams
        assert not h.client._desired_streams()
        assert await asyncio.to_thread(released.wait, 2)
        await h.client._unsubscribe_trade_ticks(IID)

    h.run(run())
    assert h.rust.subscribe.call_args_list == [SUB, UNSUB, UNSUB, UNSUB]


@pytest.mark.parametrize("action", ["resubscribe", "replace", "release", "offline"])
def test_cleanup_never_unsubscribes_a_replacement_or_retired_session(h, monkeypatch, action):
    monkeypatch.setattr(connection, "_UNSUBSCRIBE_RETRY", 0.035)
    c = h.client
    h.run(c._conn.acquire())
    h.rust.subscribe.side_effect = [None, RuntimeError("no ack"), None, None]
    h.run(c._subscribe_trade_ticks(IID))
    h.run(c._unsubscribe_trade_ticks(IID))
    expected = [SUB, UNSUB]
    if action in ("resubscribe", "replace"):
        if action == "replace":
            h.rust.connection_generation.return_value = 2
        h.run(peer(h)._subscribe_trade_ticks(IID))
        expected.append(SUB)
    elif action == "offline":
        h.rust.is_connected.return_value = False
    else:
        h.run(c._conn.release())
    h.run(asyncio.sleep(0.11))
    assert h.rust.subscribe.call_args_list == expected


@pytest.mark.parametrize("cancel_sub", [True, False])
def test_cancelled_command_settles_before_next_change(h, cancel_sub):
    entered, resume = Event(), Event()
    wire = []

    def change(securities, sub_types, is_sub, **kwargs):
        if is_sub == cancel_sub:
            entered.set()
            assert resume.wait(3)
        wire.append(is_sub)

    async def run():
        h.rust.subscribe.side_effect = change
        sub = h.client._subscribe_trade_ticks
        unsub = h.client._unsubscribe_trade_ticks
        if not cancel_sub:
            await sub(IID)
        task = asyncio.create_task((sub if cancel_sub else unsub)(IID))
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            task.cancel()
            task2 = asyncio.create_task((unsub if cancel_sub else sub)(IID))
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            assert not task.done()
        finally:
            resume.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        await task2

    h.run(run())
    assert wire == ([True, False] if cancel_sub else [True, False, True])
    assert bool(h.client._active_streams) is not cancel_sub


@pytest.mark.parametrize("kind", ["trade_ticks", "bars"])
def test_early_push_only_reaches_consumer_requesting_that_session(h, kind):
    from nautilus_trader.model.data import BarType

    from futu_opend_nt.constants import FUTU_PROTO_KL, FUTU_PROTO_TICKER
    from tests.python.test_data_live import kl_push
    from tests.python.test_stream_lifecycle import START, ticker

    a, b = h.client, peer(h, us_session="ALL")
    b._handle_data = h.data.append
    pending, release = Event(), Event()
    iid = InstrumentId.from_str("AAPL.NASDAQ")
    arg = iid if kind == "trade_ticks" else BarType.from_str(f"{iid}-1-MINUTE-LAST-EXTERNAL")
    if kind == "trade_ticks":
        msg = {"proto_id": FUTU_PROTO_TICKER, "data": {"market": 11, "code": "AAPL", "tickers": [ticker(1)]}}
    else:
        msg = {"proto_id": FUTU_PROTO_KL, "data": dict(kl_push(START, 345.6), market=11, code="AAPL")}

    def wait_for_callback(*args, **kwargs):
        pending.set()
        assert release.wait(3)

    async def run():
        h.rust.subscribe.side_effect = wait_for_callback
        first = asyncio.create_task(getattr(a, "_subscribe_" + kind)(arg))
        try:
            assert await asyncio.to_thread(pending.wait, 2)
            second = asyncio.create_task(getattr(b, "_subscribe_" + kind)(arg))
            await asyncio.sleep(0)
            a._dispatch_push(msg)
            b._dispatch_push(msg)
            if kind == "bars":
                assert arg in a._partial_bars
                assert arg not in b._partial_bars
            else:
                assert len(h.data) == 1
                assert h.data[0].instrument_id == iid
        finally:
            release.set()
        await asyncio.gather(first, second)
        assert not b._active_streams

    h.run(run())


def test_last_release_is_not_queued_behind_all_detached_streams(h):
    c, manager = h.client, h.client._conn
    pending, resume = Event(), Event()

    def wait_one(*args):
        if not args[2]:
            pending.set()
            assert resume.wait(3)

    async def run():
        await manager.acquire()
        await manager.acquire()
        c._acquired = True
        h.rust.subscribe.side_effect = wait_one
        for code in ("AAPL", "MSFT", "NVDA", "AMD", "AMZN"):
            await c._subscribe_trade_ticks(InstrumentId.from_str(code + ".NASDAQ"))
        await c._disconnect()
        try:
            assert await asyncio.to_thread(pending.wait, 2)
            stop = asyncio.create_task(manager.release())
            await asyncio.sleep(0)
        finally:
            resume.set()
        await stop
        assert manager.refcount == 0
        assert sum(not c.args[2] for c in h.rust.subscribe.call_args_list) == 1

    h.run(run())
