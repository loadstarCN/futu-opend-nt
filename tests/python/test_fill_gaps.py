"""A terminal status should not cause Nautilus to drop an outstanding fill."""

import asyncio
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.events.order import OrderCanceled, OrderFilled

from futu_opend_nt import FutuFillGap, execution
from futu_opend_nt.constants import FUTU_ORDER_STATUS_CANCELLED_PART, FUTU_ORDER_STATUS_FILLED_PART
from tests.python.test_execution import ACCOUNT_ID, Harness


@pytest.fixture
def h(monkeypatch):
    monkeypatch.setattr(execution, "_CONFIRMATION_DELAYS", (0.0, 0.0, 0.0))
    h = Harness()
    h.client._acquired = True
    h.client._restored_generation = h.client._conn.generation
    h.client._schedule_account_refresh = MagicMock()
    h.order = h.add_limit_order()
    h.accept(h.order)
    h.issues = []
    h.msgbus.subscribe(topic=FutuFillGap.TOPIC, handler=h.issues.append)
    try:
        yield h
    finally:
        h.run(h.client._disconnect())
        h.run(h.loop.shutdown_default_executor())
        h.loop.close()


def terminal(h, *, qty=60, avg=None):
    return dict(
        h.order_push(status=FUTU_ORDER_STATUS_CANCELLED_PART, fill_qty=qty, fill_avg_price=avg, update_timestamp=1718400005),
        trd_env=h.client._trd_env,
    )


def deal(h, fill_id, qty):
    return dict(h.fill_push(fill_id=fill_id, qty=qty, price=298), trd_env=1)


def settle(h):
    async def wait():
        await asyncio.wait_for(asyncio.gather(*h.client._lookup_tasks.values()), 3)

    h.run(wait())
    assert not h.client._lookup_tasks
    h.rust.place_order.assert_not_called()
    h.rust.modify_order.assert_not_called()


@pytest.mark.parametrize("avg", [None, 0, -1, float("nan"), float("inf"), 1])
def test_missing_average_or_impossible_increment_does_not_close_order(h, avg):
    h.client._handle_push_order(h.order_push(status=FUTU_ORDER_STATUS_FILLED_PART, fill_qty=40, fill_avg_price=297))
    missing = terminal(h, avg=avg)
    for _ in range(4):
        h.client._handle_push_order(missing)
    assert h.order.filled_qty == 40 and not h.order.is_closed
    assert len(h.client._lookup_tasks) == 1
    h.rust.get_order_list.side_effect = [
        [terminal(h, qty=20, avg=295)["order"]], [missing["order"]], [terminal(h, avg=298)["order"]],
    ]
    settle(h)
    assert [type(e) for e in h.events] == [OrderFilled, OrderFilled, OrderCanceled]
    assert h.order.filled_qty == 60 and h.order.avg_px == 298
    assert not h.issues
    h.rust.get_order_fill_list.assert_not_called()


@pytest.mark.parametrize("live", [False, True])
def test_exhaustion_reports_one_gap_then_accepts_a_late_repair(h, live):
    h.client._trd_env = int(live)
    h.rust.get_order_list.return_value = []
    h.rust.get_order_fill_list.return_value = []
    message = terminal(h)
    h.client._handle_push_order(message)
    settle(h)
    h.client._handle_push_order(message)
    assert not h.client._lookup_tasks
    assert not h.events and not h.order.is_closed
    (gap,) = h.issues
    assert gap.account_id == ACCOUNT_ID and gap.instrument_id == h.order.instrument_id
    assert gap.client_order_id == h.order.client_order_id and gap.venue_order_id == h.order.venue_order_id
    assert gap.reported_qty == Decimal("60") and gap.delivered_qty == Decimal("0")
    assert h.rust.get_order_fill_list.call_count == (3 if live else 0)
    assert h.rust.get_order_list.call_count == (0 if live else 3)
    if live:
        h.client._handle_push_fill(deal(h, 1, 60))
    else:
        h.client._handle_push_order(terminal(h, avg=298))
    assert [type(e) for e in h.events] == [OrderFilled, OrderCanceled]
    assert h.order.filled_qty == 60 and h.order.status == OrderStatus.CANCELED


@pytest.mark.parametrize("before", [True, False])
def test_live_terminal_waits_for_all_deal_ids_with_a_lagging_engine(h, before):
    h.client._trd_env = 1
    queued = []
    h.client.generate_order_filled = lambda **kwargs: queued.append(("fill", int(kwargs["last_qty"])))
    h.client.generate_order_canceled = lambda **kwargs: queued.append(("cancel", None))
    first, second = deal(h, 1, 40), deal(h, 2, 20)
    if before:
        h.client._handle_push_fill(first)
    h.client._handle_push_order(terminal(h, avg=298))
    h.client._handle_push_fill(first)
    assert queued == [("fill", 40)]
    h.rust.get_order_fill_list.return_value = [first["fill"], second["fill"], second["fill"]]
    settle(h)
    h.client._handle_push_fill(second)
    h.client._handle_push_order(terminal(h, avg=298))
    assert queued == [("fill", 40), ("fill", 20), ("cancel", None)]
    assert not h.issues and h.rust.get_order_fill_list.call_count == 1
    h.rust.get_order_list.assert_not_called()


def test_cancellation_with_existing_quantity_needs_no_new_price(h):
    h.client._handle_push_order(h.order_push(status=FUTU_ORDER_STATUS_FILLED_PART, fill_qty=60, fill_avg_price=297))
    h.client._handle_push_order(terminal(h))
    assert [type(e) for e in h.events] == [OrderFilled, OrderCanceled]
    assert not h.client._lookup_tasks and not h.issues


@pytest.mark.parametrize("missing", [None, 0.0, 101.0, -1, float("nan")])
@pytest.mark.parametrize("live", [False, True])
def test_missing_total_must_be_read_back_before_partial_cancellation(h, missing, live):
    if live:
        h.client._trd_env = 1
        h.client._handle_push_fill(deal(h, 1, 40))
        h.rust.get_order_fill_list.return_value = [deal(h, 1, 40)["fill"], deal(h, 2, 20)["fill"]]
    else:
        h.client._handle_push_order(h.order_push(status=FUTU_ORDER_STATUS_FILLED_PART, fill_qty=40, fill_avg_price=298))
    broken = terminal(h, qty=missing, avg=298)
    for _ in range(3):
        h.client._handle_push_order(broken)
    assert h.order.filled_qty == 40 and not h.order.is_closed
    assert len(h.client._lookup_tasks) == 1
    h.rust.get_order_list.side_effect = [[broken["order"]], [terminal(h, avg=298)["order"]]]
    settle(h)
    assert h.rust.get_order_list.call_count == 2
    assert h.rust.get_order_fill_list.call_count == int(live)
    assert [type(e) for e in h.events] == [OrderFilled, OrderFilled, OrderCanceled]
    assert h.order.filled_qty == 60 and not h.issues


def test_missing_total_exhaustion_preserves_previous_fill_without_inventing_a_total(h):
    h.client._handle_push_order(h.order_push(status=FUTU_ORDER_STATUS_FILLED_PART, fill_qty=40, fill_avg_price=298))
    h.client._handle_push_order(terminal(h, qty=None))
    # A working-order snapshot with a price does not establish the final quantity.
    h.rust.get_order_list.return_value = [
        h.order_push(status=FUTU_ORDER_STATUS_FILLED_PART, fill_qty=40, fill_avg_price=298, update_timestamp=1718400005)["order"],
    ]
    settle(h)
    assert h.rust.get_order_list.call_count == 3 and not h.order.is_closed
    (issue,) = h.issues
    assert issue.reported_qty is None and issue.delivered_qty == 40
    h.client._handle_push_order(terminal(h, avg=298))
    assert h.order.filled_qty == 60 and h.order.status == OrderStatus.CANCELED


@pytest.mark.parametrize("qty", [None, 0, 20, 110])
def test_inconsistent_full_fill_does_not_consume_terminal_status(h, qty):
    h.client._handle_push_order(h.order_push(status=11, fill_qty=qty, fill_avg_price=290))
    assert not h.events and not h.order.is_closed
    h.rust.get_order_list.return_value = [h.order_push(status=11, fill_qty=100, fill_avg_price=291)["order"]]
    settle(h)
    assert h.order.status == OrderStatus.FILLED and h.order.avg_px == 291 and len(h.events) == 1


def test_a_new_account_cannot_settle_an_old_fill_gap(h):
    h.client._handle_push_order(terminal(h))
    h.client._acc_id += 1
    settle(h)
    h.rust.get_order_list.assert_not_called()
    assert not h.events and not h.issues


def test_matching_average_on_working_snapshot_does_not_erase_original_cancel(h):
    h.client._handle_push_order(terminal(h))
    h.rust.get_order_list.return_value = [
        h.order_push(status=FUTU_ORDER_STATUS_FILLED_PART, fill_qty=60, fill_avg_price=298, update_timestamp=1718400005)["order"],
    ]
    settle(h)
    assert [type(e) for e in h.events] == [OrderFilled, OrderCanceled]
    assert h.order.filled_qty == 60 and h.order.status == OrderStatus.CANCELED
    assert not h.issues


@pytest.mark.parametrize("operation", ["cancel", "modify"])
def test_no_further_writes_for_an_order_already_canceled_at_the_broker(h, operation):
    h.client._handle_push_order(terminal(h))
    command = SimpleNamespace(client_order_id=h.order.client_order_id, venue_order_id=h.order.venue_order_id)
    h.run(getattr(h.client, f"_{operation}_order")(command))
    h.rust.modify_order.assert_not_called()
    h.client._handle_push_order(terminal(h, avg=298))
    settle(h)
    assert h.order.filled_qty == 60 and h.order.status == OrderStatus.CANCELED
