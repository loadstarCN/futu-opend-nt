"""Exercise push/ack order, subscription rollback and broker stream ownership."""

import asyncio
from threading import Event

import pytest
from nautilus_trader.model.data import BarType

from futu_opend_nt.constants import FUTU_KL_TYPE_1MIN
from tests.python.test_data_live import IID, Harness, kl_push

BAR = BarType.from_str(f"{IID}-1-MINUTE-LAST-EXTERNAL")
START = 1718400000.0


@pytest.fixture
def h():
    harness = Harness()
    harness.rust.is_connected.return_value = True
    harness.rust.connection_generation.return_value = 1
    yield harness
    harness.loop.close()


def ticker(sequence, **overrides):
    return dict({"price": 345.2, "volume": 100, "dir": 1, "timestamp": START, "sequence": sequence}, **overrides)


def trades(*rows):
    return {"market": 1, "code": "00700", "tickers": list(rows)}


@pytest.mark.parametrize(("kind", "target"), [("bars", BAR), ("trade_ticks", IID)])
def test_push_before_ack_and_unsubscribe_before_reply(h, kind, target):
    client = h.client
    entered, resume = Event(), Event()

    def subscribe(securities, sub_types, is_sub, **kwargs):
        if is_sub:
            entered.set()
            assert resume.wait(3)

    async def exercise():
        h.rust.subscribe.side_effect = subscribe
        task = asyncio.create_task(getattr(client, "_subscribe_" + kind)(target))
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            if kind == "bars":
                client._handle_push_kl(kl_push(START, 345.2))
                client._handle_push_kl(kl_push(START + 60, 345.4))
            else:
                client._handle_push_ticker(trades(ticker(10)))
            stop = asyncio.create_task(getattr(client, "_unsubscribe_" + kind)(target))
            await asyncio.sleep(0)
        finally:
            resume.set()
        await asyncio.gather(task, stop)

    h.run(exercise())
    assert len(h.data) == 1
    assert [call.args[2] for call in h.rust.subscribe.call_args_list] == [True, False]
    assert not client._desired_streams()
    assert not client._active_streams
    assert not client._partial_bars


def test_rejected_subscriptions_clear_native_registration_so_engine_can_retry(h):
    c = h.client
    h.rust.subscribe.side_effect = RuntimeError("denied")
    c._add_subscription_trade_ticks(IID)
    c._add_subscription_bars(BAR)
    h.run(c._subscribe_trade_ticks(IID))
    h.run(c._subscribe_bars(BAR))
    assert not c.subscribed_trade_ticks()
    assert not c.subscribed_bars()
    assert not c._desired_streams()
    h.rust.subscribe.side_effect = None
    h.run(c._subscribe_trade_ticks(IID))
    h.run(c._subscribe_bars(BAR))
    assert len(c._active_streams) == 2


def test_unsupported_bar_subscription_does_not_remain_registered(h):
    bt = BarType.from_str(f"{IID}-2-MINUTE-LAST-EXTERNAL")
    h.client._add_subscription_bars(bt)
    h.run(h.client._subscribe_bars(bt))
    assert not h.client.subscribed_bars()
    h.rust.subscribe.assert_not_called()


def test_explicit_disconnect_drops_partial_bar_when_execution_keeps_socket(h):
    c = h.client
    h.run(c._conn.acquire())
    h.run(c._conn.acquire())
    c._acquired = True
    h.run(c._subscribe_bars(BAR))
    c._handle_push_kl(kl_push(START, 345.2))
    assert BAR in c._partial_bars
    h.run(c._disconnect())
    assert c._conn.refcount == 1
    assert not c._partial_bars
    assert (IID, FUTU_KL_TYPE_1MIN) in c._subscribed_bars
    h.run(c._conn.release())


@pytest.mark.parametrize("state", ["lost", "replaced"])
def test_offline_bar_cannot_be_finalized_by_the_flush_timer(h, state):
    c = h.client
    h.run(c._subscribe_bars(BAR))
    c._handle_push_kl(kl_push(START, 345.2))
    if state == "lost":
        h.rust.is_connected.return_value = False
    else:
        h.rust.connection_generation.return_value += 1
    c._flush_completed_bars()
    assert not h.data
    assert not c._partial_bars


@pytest.mark.parametrize("reply_failed", [False, True])
def test_subscribe_reply_belongs_only_to_the_request_session(h, reply_failed):
    def old_session(*args, **kwargs):
        h.rust.connection_generation.return_value = 2
        if reply_failed:
            raise RuntimeError("late error")

    c = h.client
    h.rust.subscribe.side_effect = old_session
    h.run(c._subscribe_trade_ticks(IID))
    assert IID in c._subscribed_trade_ticks
    assert not c._active_streams
    h.rust.subscribe.side_effect = None
    h.run(c._restore_subscriptions())
    assert len(c._active_streams) == 1
    assert c._restored_generation == 2
    assert h.rust.subscribe.call_count == 2
