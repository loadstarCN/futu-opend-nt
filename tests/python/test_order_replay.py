"""Order push handling with a delayed execution engine and replayed OpenD rows."""

import asyncio
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.events.order import OrderCanceled, OrderFilled, OrderUpdated
from nautilus_trader.model.identifiers import VenueOrderId

from futu_opend_nt import execution
from futu_opend_nt.constants import (
    FUTU_ORDER_STATUS_CANCELLED_ALL,
    FUTU_ORDER_STATUS_CANCELLED_PART,
    FUTU_ORDER_STATUS_CANCELLING_ALL,
    FUTU_ORDER_STATUS_CANCELLING_PART,
    FUTU_ORDER_STATUS_FAILED,
    FUTU_ORDER_STATUS_FILL_CANCELLED,
    FUTU_ORDER_STATUS_FILLED_ALL,
    FUTU_ORDER_STATUS_FILLED_PART,
    FUTU_ORDER_STATUS_SUBMITTED,
    FUTU_ORDER_STATUS_SUBMITTING,
    FUTU_ORDER_STATUS_TIMEOUT,
    FUTU_ORDER_STATUS_WAITING_SUBMIT,
)
from tests.python.test_execution import Harness

TIME = 1718400000


@pytest.fixture
def h(monkeypatch):
    monkeypatch.setattr(execution, "_CONFIRMATION_DELAYS", (0.0, 0.0, 0.0))
    h = Harness()
    h.client._schedule_account_refresh = MagicMock()
    h.order = h.add_limit_order()
    h.cache.add_venue_order_id(h.order.client_order_id, VenueOrderId("555"))
    yield h
    h.run(h.client._disconnect())
    h.run(h.loop.shutdown_default_executor())
    h.loop.close()


def push(h, status=FUTU_ORDER_STATUS_SUBMITTED, t=1, **kwargs):
    h.client._handle_push_order(h.order_push(status=status, update_timestamp=TIME + t, **kwargs))


@pytest.mark.parametrize("notice", [FUTU_ORDER_STATUS_WAITING_SUBMIT, FUTU_ORDER_STATUS_SUBMITTING])
@pytest.mark.parametrize("result, expected", [
    (FUTU_ORDER_STATUS_SUBMITTED, OrderStatus.ACCEPTED),
    (FUTU_ORDER_STATUS_FAILED, OrderStatus.REJECTED),
    (FUTU_ORDER_STATUS_CANCELLED_ALL, OrderStatus.CANCELED),
])
def test_local_notice_time_cannot_hide_a_broker_decision(h, notice, result, expected):
    push(h, notice, t=1.8)
    push(h, result, t=1)
    push(h, notice, t=1.8)
    push(h, result, t=1)
    assert h.order.status == expected
    assert len(h.events) == 1


def test_newer_transient_cannot_block_a_change_or_let_old_terms_replay(h):
    push(h, t=1)
    push(h, FUTU_ORDER_STATUS_SUBMITTING, t=3.8)
    push(h, t=3, price=301.0)
    push(h, t=2, price=302.0)
    push(h, FUTU_ORDER_STATUS_CANCELLING_ALL, t=4.8)
    push(h, FUTU_ORDER_STATUS_CANCELLED_ALL, t=4, price=301.0)
    assert float(h.order.price) == 301.0
    assert h.order.status == OrderStatus.CANCELED
    assert len(h.events_of(OrderUpdated)) == 1


def test_pending_cancel_can_deliver_a_fill_without_masking_final_broker_time(h):
    push(h)
    for status, stamp in [(FUTU_ORDER_STATUS_CANCELLING_PART, 2.9), (FUTU_ORDER_STATUS_CANCELLED_PART, 2)]:
        push(h, status, t=stamp, fill_qty=40, fill_avg_price=299.0)
    assert h.order.status == OrderStatus.CANCELED and h.order.filled_qty == 40
    assert len(h.events_of(OrderFilled)) == len(h.events_of(OrderCanceled)) == 1


def test_lagging_cache_does_not_duplicate_modifications_or_terminal_events(h):
    h.accept(h.order)
    h.client.generate_order_updated = MagicMock()
    h.client.generate_order_canceled = MagicMock()
    for status, t, price in [
        (FUTU_ORDER_STATUS_SUBMITTED, 4, 311.0),
        (FUTU_ORDER_STATUS_SUBMITTED, 4, 311.0),
        (FUTU_ORDER_STATUS_SUBMITTED, 2, 309.0),
        (FUTU_ORDER_STATUS_CANCELLED_ALL, 5, 311.0),
        (FUTU_ORDER_STATUS_CANCELLED_ALL, 5, 311.0),
        (FUTU_ORDER_STATUS_SUBMITTED, 7, 300.5),
    ]:
        push(h, status, t, price=price)
    assert [str(c.kwargs["price"]) for c in h.client.generate_order_updated.call_args_list] == ["311.000"]
    h.client.generate_order_canceled.assert_called_once()


def test_initial_acceptance_and_failure_while_cache_lags(h):
    h.client.generate_order_accepted = MagicMock()
    h.client.generate_order_updated = MagicMock()
    h.client.generate_order_rejected = MagicMock()
    h.client.generate_order_canceled = MagicMock()
    push(h)
    push(h, t=2, price=310.0)
    push(h, t=2, price=310.0)
    push(h, FUTU_ORDER_STATUS_FAILED, t=3)
    push(h, FUTU_ORDER_STATUS_FAILED, t=4)
    h.client.generate_order_accepted.assert_called_once()
    h.client.generate_order_updated.assert_called_once()
    h.client.generate_order_canceled.assert_called_once()
    h.client.generate_order_rejected.assert_not_called()


def test_rejection_cannot_be_followed_by_stale_acceptance(h):
    h.client.generate_order_accepted = MagicMock()
    h.client.generate_order_rejected = MagicMock()
    push(h, FUTU_ORDER_STATUS_FAILED, t=3)
    push(h, FUTU_ORDER_STATUS_FAILED, t=3)
    push(h, FUTU_ORDER_STATUS_SUBMITTED, t=2)
    h.client.generate_order_accepted.assert_not_called()
    h.client.generate_order_rejected.assert_called_once()


def test_delayed_engine_receives_legitimate_return_to_original_price(h):
    h.accept(h.order)
    h.client.generate_order_updated = MagicMock()
    push(h, t=2, price=301.0)
    push(h, t=3, price=300.0)
    push(h, t=3, price=300.0)
    assert [float(x.kwargs["price"]) for x in h.client.generate_order_updated.call_args_list] == [301.0, 300.0]


def test_stale_order_update_cannot_change_cached_terms(h):
    h.accept(h.order)
    push(h, t=3, price=301.0)
    push(h, t=2, price=302.0)
    push(h, t=3, price=301.0)
    assert float(h.order.price) == 301.0
    assert len(h.events_of(OrderUpdated)) == 1


def test_failed_event_is_retryable(h):
    h.accept(h.order)
    emit = h.client.generate_order_updated
    h.client.generate_order_updated = MagicMock(side_effect=RuntimeError("not delivered"))
    push(h, t=3, price=303.0)
    h.client.generate_order_updated = emit
    push(h, t=3, price=303.0)
    assert float(h.order.price) == 303.0


def test_pending_cancellation_is_still_open_until_broker_confirms(h):
    h.rust.get_order_list.return_value = [
        h.order_push(order_id=k, status=s, fill_qty=filled, fill_avg_price=298.0 if filled else 0.0)["order"]
        for k, s, filled in [
            (1, FUTU_ORDER_STATUS_CANCELLING_PART, 40),
            (2, FUTU_ORDER_STATUS_CANCELLING_ALL, 0),
            (3, FUTU_ORDER_STATUS_CANCELLED_ALL, 0),
            (4, FUTU_ORDER_STATUS_CANCELLED_PART, 40),
        ]
    ]
    rows = h.run(
        h.client.generate_order_status_reports(SimpleNamespace(instrument_id=h.order.instrument_id, open_only=True))
    )
    assert [(r.venue_order_id.value, r.order_status) for r in rows] == [
        ("1", OrderStatus.PENDING_CANCEL),
        ("2", OrderStatus.PENDING_CANCEL),
    ]


def test_stale_terminal_with_lower_cumulative_fill_does_not_lose_an_increment(h):
    h.accept(h.order)
    push(h, FUTU_ORDER_STATUS_FILLED_PART, 4, fill_qty=60, fill_avg_price=298.0)
    push(h, FUTU_ORDER_STATUS_CANCELLED_PART, 2, fill_qty=30, fill_avg_price=296.0)
    push(h, FUTU_ORDER_STATUS_FILLED_ALL, 5, fill_qty=100, fill_avg_price=298.8)
    assert [int(e.last_qty) for e in h.events_of(OrderFilled)] == [60, 40]
    assert not h.events_of(OrderCanceled)
    assert h.order.status == OrderStatus.FILLED


def test_same_terminal_row_with_late_average_supplies_initially_missing_fill(h):
    h.accept(h.order)
    push(h, FUTU_ORDER_STATUS_FILLED_ALL, 4, fill_qty=100, fill_avg_price=None)
    assert not h.events_of(OrderFilled)
    push(h, FUTU_ORDER_STATUS_FILLED_ALL, 4, fill_qty=100, fill_avg_price=300.0)
    push(h, FUTU_ORDER_STATUS_FILLED_ALL, 4, fill_qty=100, fill_avg_price=300.0)
    assert len(h.events_of(OrderFilled)) == 1 and h.order.status == OrderStatus.FILLED


def settle_lookups(h):
    async def finish():
        pending = list(h.client._lookup_tasks.values())
        assert len(pending) == 1
        await asyncio.wait_for(asyncio.gather(*pending), 3)

    h.run(finish())
    assert not h.client._lookup_tasks
    h.rust.place_order.assert_not_called()
    h.rust.place_combo_order.assert_not_called()
    h.rust.modify_order.assert_not_called()


def test_timeout_state_is_unconfirmed_and_queryable_until_open_d_confirms(h):
    wait = h.order_push(status=FUTU_ORDER_STATUS_TIMEOUT)["order"]
    confirm = h.order_push(status=FUTU_ORDER_STATUS_SUBMITTED, remark="", update_timestamp=TIME + 2)["order"]
    h.rust.get_order_list.side_effect = [[wait], [confirm]]
    push(h, FUTU_ORDER_STATUS_TIMEOUT)
    push(h, FUTU_ORDER_STATUS_TIMEOUT)
    assert not h.events and h.order.status == OrderStatus.SUBMITTED
    settle_lookups(h)
    assert h.order.status == OrderStatus.ACCEPTED
    assert h.rust.get_order_list.call_count == 2
    assert len(h.events) == 1


@pytest.mark.parametrize("outcome", ["unresolved", "different_id", "error", "wrong_security"])
def test_exhausted_status_queries_do_not_invent_a_rejection_or_resubmit(h, outcome):
    if outcome == "unresolved":
        row = h.order_push(status=FUTU_ORDER_STATUS_TIMEOUT)
    elif outcome == "wrong_security":
        row = h.order_push(code="AAPL")
    elif outcome == "different_id":
        row = h.order_push(order_id=666, remark="O-1")
    else:
        row = h.order_push()
        h.rust.get_order_list.side_effect = RuntimeError("read failed")
    h.rust.get_order_list.return_value = [row["order"]]
    push(h, FUTU_ORDER_STATUS_TIMEOUT)
    settle_lookups(h)
    assert not h.events and h.order.status == OrderStatus.SUBMITTED
    assert h.rust.get_order_list.call_count == 3
    assert h.cache.venue_order_id(h.order.client_order_id) == VenueOrderId("555")
    push(h)
    assert h.order.status == OrderStatus.ACCEPTED


def test_pending_timeout_stays_in_open_status_reports(h):
    h.rust.get_order_list.return_value = [h.order_push(status=FUTU_ORDER_STATUS_TIMEOUT)["order"]]
    rows = h.run(
        h.client.generate_order_status_reports(SimpleNamespace(instrument_id=h.order.instrument_id, open_only=True))
    )
    assert [r.order_status for r in rows] == [OrderStatus.SUBMITTED]
    assert not h.events and not h.client._lookup_tasks


def test_new_push_settles_confirmation_while_an_older_snapshot_is_in_flight(h):
    async def deliver():
        push(h, FUTU_ORDER_STATUS_SUBMITTED, t=5)

    def query(*args):
        asyncio.run_coroutine_threadsafe(deliver(), h.loop).result(timeout=2)
        return [h.order_push(status=FUTU_ORDER_STATUS_FAILED, update_timestamp=TIME + 2)["order"]]

    h.rust.get_order_list.side_effect = query
    push(h, FUTU_ORDER_STATUS_TIMEOUT)
    settle_lookups(h)
    assert h.order.status == OrderStatus.ACCEPTED
    assert len(h.events) == 1
    h.rust.get_order_list.assert_called_once()


def test_timeout_after_broker_acceptance_cannot_cancel_an_order(h):
    h.accept(h.order)
    push(h, FUTU_ORDER_STATUS_TIMEOUT)
    assert not h.client._lookup_tasks and not h.events
    assert h.order.status == OrderStatus.ACCEPTED


def test_timeout_resolution_includes_live_deals_before_cancellation(h):
    h.client._trd_env = 1
    h.rust.get_order_list.return_value = [
        h.order_push(status=FUTU_ORDER_STATUS_CANCELLED_PART, fill_qty=15.0, fill_avg_price=299.8)["order"]
    ]
    h.rust.get_order_fill_list.return_value = [h.fill_push(qty=15.0)["fill"]]
    h.client._handle_push_order(dict(h.order_push(status=FUTU_ORDER_STATUS_TIMEOUT), trd_env=1))
    settle_lookups(h)
    assert h.order.status == OrderStatus.CANCELED and int(h.order.filled_qty) == 15
    assert [type(e) for e in h.events[-2:]] == [OrderFilled, OrderCanceled]


def test_invalid_cumulative_snapshot_cannot_block_later_valid_fill(h):
    h.accept(h.order)
    push(h, FUTU_ORDER_STATUS_FILLED_ALL, t=2, fill_qty=110.0, fill_avg_price=299.0)
    push(h, FUTU_ORDER_STATUS_FILLED_ALL, t=3, fill_qty=100.0, fill_avg_price=299.0)
    assert int(h.order.filled_qty) == 100
    assert len(h.events_of(OrderFilled)) == 1


def test_rolled_back_order_is_not_evidence_of_a_new_simulated_fill(h):
    h.accept(h.order)
    push(h, FUTU_ORDER_STATUS_FILL_CANCELLED, t=3, fill_qty=100, fill_avg_price=299.0)
    assert not h.events_of(OrderFilled)
    assert h.order.status == OrderStatus.CANCELED


@pytest.mark.parametrize("kind", ["timeout", "bust", "labels"])
def test_history_and_live_merge_reference_last_confirmed_order(h, kind):
    base = h.order_push(status=FUTU_ORDER_STATUS_SUBMITTED, price=301.0, update_timestamp=TIME + 3)["order"]
    if kind == "timeout":
        second = h.order_push(status=FUTU_ORDER_STATUS_TIMEOUT, update_timestamp=TIME + 4)["order"]
    elif kind == "bust":
        base.update(order_status=FUTU_ORDER_STATUS_FILLED_ALL, fill_qty=100.0, fill_avg_price=300.0)
        second = h.order_push(status=FUTU_ORDER_STATUS_FILL_CANCELLED, fill_qty=0.0, update_timestamp=TIME + 4)["order"]
    else:
        base.update(update_timestamp=None, update_time="2024-06-15 02:40:02.001")
        second = dict(base, update_time="2024-06-15 02:40:03.001", price=302.0)
    h.rust.get_order_list.return_value = [base, second]
    (report,) = h.run(h.client.generate_order_status_reports(SimpleNamespace(instrument_id=h.order.instrument_id)))
    if kind == "bust":
        assert report.order_status == OrderStatus.CANCELED and report.filled_qty == 0 and report.avg_px is None
    else:
        assert report.order_status == OrderStatus.ACCEPTED
        assert int(report.price) == (302 if kind == "labels" else 301)
