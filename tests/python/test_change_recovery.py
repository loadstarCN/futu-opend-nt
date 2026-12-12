"""A lost modification response must be resolved from the broker, never resent."""

import asyncio
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.events.order import (
    OrderCanceled,
    OrderCancelRejected,
    OrderFilled,
    OrderModifyRejected,
    OrderUpdated,
)
from nautilus_trader.model.objects import Price, Quantity

from futu_opend_nt import execution
from futu_opend_nt.connection import FutuConnectionManager
from futu_opend_nt.constants import (
    FUTU_ORDER_STATUS_CANCELLED_ALL,
    FUTU_ORDER_STATUS_CANCELLED_PART,
    FUTU_ORDER_STATUS_FILLED_PART,
    FUTU_ORDER_STATUS_SUBMITTED,
    FUTU_ORDER_STATUS_TIMEOUT,
)
from tests.python.fake_opend import FakeOpenD, f_bytes, f_double, f_str, f_varint
from tests.python.test_execution import Harness
from tests.python.test_trade_queries import header


@pytest.fixture
def h(monkeypatch):
    monkeypatch.setattr(execution, "_CONFIRMATION_DELAYS", (0.0, 0.0, 0.0))
    h = Harness()
    h.client._schedule_account_refresh = MagicMock()
    h.order = h.add_limit_order()
    h.accept(h.order)
    h.command = SimpleNamespace(
        client_order_id=h.order.client_order_id,
        venue_order_id=h.order.venue_order_id,
        quantity=Quantity.from_int(120),
        price=Price.from_str("310.000"),
        trigger_price=None,
    )
    h.rust.modify_order.side_effect = ConnectionError("reply lost")
    try:
        yield h
    finally:
        h.run(h.client._disconnect())
        h.run(h.loop.shutdown_default_executor())
        h.loop.close()


def row(h, status=FUTU_ORDER_STATUS_SUBMITTED, t=1, **fields):
    return h.order_push(status=status, update_timestamp=1718400000.0 + t, **fields)["order"]


def request(h, *, cancel=False):
    if cancel:
        h.pending_cancel(h.order)
        h.run(h.client._cancel_order(h.command))
    else:
        h.pending_update(h.order)
        h.run(h.client._modify_order(h.command))


@pytest.mark.parametrize("bad", ["qty", "price", "stock_connect"])
def test_unrepresentable_change_rejects_locally_before_allocating_a_lookup(h, bad):
    if bad == "qty":
        h.command.quantity = Quantity.from_str("123.45")
    elif bad == "price":
        h.command.price = Price.from_str("299.9999")
    else:
        from futu_opend_nt.parsing.instruments import parse_futu_instrument

        cn = parse_futu_instrument({"market": 21, "code": "600519", "lot_size": 100, "sec_type": 3})
        h.cache.add_instrument(cn)
        h.order = h.add_limit_order(instrument=cn, client_order_id="CN-1")
        h.accept(h.order, "888")
        h.client._trd_market_auth_list = [4]
        h.command.client_order_id = h.order.client_order_id
        h.command.venue_order_id = h.order.venue_order_id
    request(h)
    h.rust.modify_order.assert_not_called()
    h.rust.get_order_list.assert_not_called()
    assert not h.client._pending_edits and not h.client._lookup_tasks
    assert h.order.status == OrderStatus.ACCEPTED and len(h.events_of(OrderModifyRejected)) == 1


def settle(h):
    async def wait():
        await asyncio.wait_for(asyncio.gather(*list(h.client._lookup_tasks.values())), 3)

    h.run(wait())
    assert not h.client._lookup_tasks
    h.rust.modify_order.assert_called_once()
    h.rust.place_order.assert_not_called()
    h.rust.place_combo_order.assert_not_called()
    assert not h.events_of(OrderModifyRejected)
    assert not h.events_of(OrderCancelRejected)


def test_lost_amendment_checks_both_quantity_and_price(h):
    success = row(h, qty=120, price=310, t=4)
    h.rust.get_order_list.side_effect = [
        [row(h, qty=120, price=None)],
        [row(h, qty=100, price=310, t=2)],
        [row(h, qty=120, price=300, t=3)],
        [success],
    ]
    request(h)
    assert not h.events
    settle(h)
    h.client._handle_push_order(dict(h.order_push(), order=success))
    assert [type(e) for e in h.events] == [OrderUpdated]
    assert float(h.order.price) == 310 and int(h.order.quantity) == 120
    assert h.order.status == OrderStatus.ACCEPTED
    assert h.rust.get_order_list.call_count == 4
    assert not h.client._pending_edits


@pytest.mark.parametrize("lost_ack", [True, False])
def test_amendment_push_before_reply_is_delivered_exactly_once(h, lost_ack):
    async def push():
        h.client._handle_push_order(h.order_push(qty=120, price=310))

    def modify(*args):
        asyncio.run_coroutine_threadsafe(push(), h.loop).result(timeout=2)
        if lost_ack:
            raise TimeoutError("ack timeout")

    h.rust.modify_order.side_effect = modify
    request(h)
    settle(h)
    assert [type(e) for e in h.events] == [OrderUpdated]
    h.rust.get_order_list.assert_not_called()
    assert not h.client._pending_edits


@pytest.mark.parametrize("cancel", [True, False])
@pytest.mark.parametrize("outcome", ["unknown", "wrong_order", "wrong_side", "wrong_code", "timeout", "read_failed"])
def test_no_false_ack_or_rejection_before_late_confirmation(h, cancel, outcome):
    other = row(h, qty=120, price=310)
    if outcome == "unknown":
        h.rust.get_order_list.return_value = []
    elif outcome == "read_failed":
        h.rust.get_order_list.side_effect = RuntimeError("offline")
    else:
        changes = {
            "wrong_order": dict(order_id=999, remark="O-1"),
            "wrong_side": dict(trd_side=2),
            "wrong_code": dict(code="09988"),
            "timeout": dict(order_status=FUTU_ORDER_STATUS_TIMEOUT),
        }
        h.rust.get_order_list.return_value = [other | changes[outcome]]
    request(h, cancel=cancel)
    settle(h)
    assert not h.events
    assert h.order.status == (OrderStatus.PENDING_CANCEL if cancel else OrderStatus.PENDING_UPDATE)
    assert h.rust.get_order_list.call_count == 4
    effective = h.order_push(status=FUTU_ORDER_STATUS_CANCELLED_ALL) if cancel else h.order_push(qty=120, price=310)
    h.client._handle_push_order(effective)
    h.client._handle_push_order(effective)
    assert [type(e) for e in h.events] == [OrderCanceled if cancel else OrderUpdated]
    assert not h.client._pending_edits


@pytest.mark.parametrize("live", [True, False])
def test_cancel_snapshot_includes_missing_fills_before_terminal_state(h, live):
    h.client._trd_env = int(live)
    h.rust.get_order_list.side_effect = [
        [row(h)],
        [row(h, FUTU_ORDER_STATUS_CANCELLED_PART, t=3, fill_qty=15, fill_avg_price=299.0)],
    ]
    h.rust.get_order_fill_list.return_value = [h.fill_push(qty=15.0, price=299.0)["fill"]]
    request(h, cancel=True)
    settle(h)
    assert [type(e) for e in h.events] == [OrderFilled, OrderCanceled]
    assert int(h.order.filled_qty) == 15 and h.order.status == OrderStatus.CANCELED
    assert h.rust.get_order_fill_list.call_count == int(live)


def test_partial_fill_also_confirms_matching_amendment(h):
    h.rust.get_order_list.return_value = [
        row(h, FUTU_ORDER_STATUS_FILLED_PART, qty=120, price=310, fill_qty=10, fill_avg_price=299)
    ]
    request(h)
    settle(h)
    assert int(h.order.filled_qty) == 10 and int(h.order.quantity) == 120
    assert float(h.order.price) == 310
    assert len(h.events_of(OrderUpdated)) == len(h.events_of(OrderFilled)) == 1


def test_fill_above_previous_order_size_follows_the_amendment_event(h):
    h.rust.get_order_list.return_value = [
        row(h, FUTU_ORDER_STATUS_FILLED_PART, qty=120, price=310, fill_qty=110, fill_avg_price=299),
    ]
    request(h)
    settle(h)
    assert [type(e) for e in h.events] == [OrderUpdated, OrderFilled]
    assert h.order.quantity == 120 and h.order.filled_qty == 110 and h.order.leaves_qty == 10


@pytest.mark.parametrize("timing", ["replayed", "unversioned", "first_after_ack", "push_before_ack"])
def test_delayed_acceptance_cannot_reverse_a_successful_amendment(h, timing):
    old = h.order_push(update_timestamp=None if timing == "unversioned" else 1718400001.0)
    new = h.order_push(qty=120, price=310, update_timestamp=1718400002.0)
    if timing != "first_after_ack":
        h.client._handle_push_order(old)
    h.rust.modify_order.side_effect = None
    if timing == "push_before_ack":
        async def confirm():
            h.client._handle_push_order(dict(new, order=dict(new["order"], update_timestamp=1718400001.0)))

        def modify(*args):
            asyncio.run_coroutine_threadsafe(confirm(), h.loop).result(timeout=2)

        h.rust.modify_order.side_effect = modify
    request(h)
    assert h.order.quantity == 120 and float(h.order.price) == 310
    for update in (old, old, new, new):
        h.client._handle_push_order(update)
        assert h.order.quantity == 120 and float(h.order.price) == 310
    assert len(h.events_of(OrderUpdated)) == 1
    # New broker evidence can legitimately restore the original price and size.
    h.client._handle_push_order(h.order_push(update_timestamp=1718400003.0))
    assert h.order.quantity == 100 and float(h.order.price) == 300
    assert len(h.events_of(OrderUpdated)) == 2
    h.rust.modify_order.assert_called_once()


def test_two_amendments_and_an_intentional_reversal_at_the_same_broker_timestamp(h):
    old = h.order_push()
    middle = h.order_push(qty=120, price=310)
    h.client._handle_push_order(old)
    h.rust.modify_order.side_effect = None
    request(h)
    h.command.quantity = Quantity.from_int(140)
    request(h)
    for update in (old, middle, old):
        h.client._handle_push_order(update)
    assert h.order.quantity == 140 and float(h.order.price) == 310
    assert len(h.events_of(OrderUpdated)) == 2

    async def reverse():
        h.client._handle_push_order(old)

    def modify(*args):
        asyncio.run_coroutine_threadsafe(reverse(), h.loop).result(timeout=2)

    h.rust.modify_order.side_effect = modify
    h.command.quantity = Quantity.from_int(100)
    h.command.price = Price.from_str("300.000")
    request(h)
    assert h.order.quantity == 100 and float(h.order.price) == 300
    assert len(h.events_of(OrderUpdated)) == 3
    assert h.rust.modify_order.call_count == 3


def test_amendment_ack_can_be_ahead_of_cache_and_the_first_order_push(h):
    h.rust.modify_order.side_effect = None
    h.client.generate_order_updated = MagicMock()
    h.client.generate_order_filled = MagicMock()
    request(h)
    assert h.order.quantity == 100
    h.client._handle_push_order(h.order_push(
        status=FUTU_ORDER_STATUS_FILLED_PART, qty=120, price=310, fill_qty=110, fill_avg_price=299,
    ))
    h.client.generate_order_updated.assert_called_once()
    h.client.generate_order_filled.assert_called_once()
    assert h.client.generate_order_filled.call_args.kwargs["last_qty"] == 110


def test_disconnect_cancels_retry_and_does_not_keep_an_old_amendment(h, monkeypatch):
    monkeypatch.setattr(execution, "_CONFIRMATION_DELAYS", (60.0,))
    h.rust.get_order_list.return_value = []
    request(h)
    h.run(h.client._disconnect())
    assert not h.client._lookup_tasks and not h.client._pending_edits
    h.rust.modify_order.assert_called_once()
    assert not h.events


@pytest.mark.parametrize("cancel", [True, False])
def test_wrong_ack_over_loopback_is_resolved_only_by_a_matching_query(h, cancel):
    """Exercise the actual PyO3 error class and native confirmation path together."""
    client = pytest.importorskip("futu_opend_nt._rust").PyFutuClient()
    gateway = FakeOpenD().start()

    def success(row):
        return f_varint(1, 0) + f_bytes(4, f_bytes(1, header(env=0)) + row)

    # The reply claims success on another order. The first query still
    # contains our old price. Only the second snapshot confirms our change.
    gateway.handlers[2205] = lambda _: success(f_varint(2, 666))
    checks = []

    def orders(_):
        checks.append(len(checks))
        changed = len(checks) == 2
        label = "2026-01-02 09:30:00"
        status = FUTU_ORDER_STATUS_CANCELLED_ALL if cancel and changed else FUTU_ORDER_STATUS_SUBMITTED
        row = (
            f_varint(1, 1)
            + f_varint(2, 1)
            + f_varint(3, status)
            + f_varint(4, 555)
            + f_str(5, "EX555")
            + f_str(6, "00700")
            + f_str(7, "TENCENT")
            + f_double(8, 120 if changed and not cancel else 100)
            + f_double(9, 310 if changed and not cancel else 300)
            + f_str(10, label)
            + f_str(11, label)
            + f_varint(15, 1)
            + f_double(17, 1767317400.0 + len(checks))
        )
        return success(f_bytes(2, row))

    gateway.handlers[2201] = orders

    async def finish():
        await asyncio.wait_for(asyncio.gather(*list(h.client._lookup_tasks.values())), 4)

    try:
        client.connect("127.0.0.1", gateway.port, "verify-receipts", 100, request_timeout_secs=2)
        h.client._client = client
        h.client._conn = FutuConnectionManager(client, "127.0.0.1", gateway.port)
        request(h, cancel=cancel)
        h.run(finish())
        assert [p for p, _ in gateway.received if p != 1004] == [1001, 2205, 2201, 2201]
        assert [type(e) for e in h.events] == [OrderCanceled if cancel else OrderUpdated]
        assert h.order.venue_order_id.value == "555"
        if not cancel:
            assert float(h.order.price) == 310 and int(h.order.quantity) == 120
    finally:
        client.disconnect()
        gateway.stop()
