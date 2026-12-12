"""OpenD may revise a deal before or after the engine receives its fill."""

from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from nautilus_trader.model.events.order import OrderFilled
from nautilus_trader.model.identifiers import VenueOrderId

from futu_opend_nt import FutuFillRevision
from futu_opend_nt.constants import FUTU_FILL_STATUS_CANCELLED, FUTU_FILL_STATUS_CHANGED
from tests.python.test_execution import ACCOUNT_ID, Harness

CANCEL = FUTU_FILL_STATUS_CANCELLED
CHANGE = FUTU_FILL_STATUS_CHANGED
TIME = 1718400002.0


@pytest.fixture
def h():
    h = Harness()
    h.client._trd_env = 1
    h.client._schedule_account_refresh = MagicMock()
    h.notices = []
    h.msgbus.subscribe(topic=FutuFillRevision.TOPIC, handler=h.notices.append)
    h.order = h.add_limit_order()
    yield h
    h.run(h.loop.shutdown_default_executor())
    h.loop.close()


def notice(h, status=0, at=TIME, **fields):
    msg = dict(h.fill_push(qty=20), trd_env=1)
    msg["fill"].update(status=status, update_timestamp=at, **fields)
    if status == CHANGE:
        msg["fill"]["price"] = fields.get("price", 298.7612)
        msg["fill"]["qty"] = fields.get("qty", 15.5)
    if status == CANCEL:
        msg["fill"]["qty"] = msg["fill"]["price"] = 0
    return msg


def send(h, *msgs):
    for msg in msgs:
        h.client._handle_push_fill(msg)


def map_order(h):
    h.client._handle_push_order(dict(h.order_push(remark=h.order.client_order_id.value), trd_env=1))


@pytest.mark.parametrize("latest", [CANCEL, CHANGE])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("tie", [False, True])
def test_before_id_mapping_only_latest_deal_is_replayed(h, latest, reverse, tie):
    original = notice(h)
    revision = notice(h, latest, TIME if tie else TIME + 2)
    versions = (revision, original) if reverse else (original, revision)
    send(h, *versions)
    assert not h.events and not h.notices
    map_order(h)
    send(h, *versions)
    assert not h.notices
    fills = h.events_of(OrderFilled)
    if latest == CANCEL:
        assert not fills and h.order.filled_qty == 0
    else:
        (event,) = fills
        assert str(event.last_qty) == "15.5" and str(event.last_px) == "298.7612"
        assert event.ts_event == int(TIME) * 10**9
    assert not h.client._early_fills


def test_delivered_fill_revisions_are_distinct_idempotent_local_notices(h):
    h.accept(h.order)
    original = notice(h)
    changed = notice(h, CHANGE, TIME + 1.123)
    revoked = notice(h, CANCEL, TIME + 2)
    send(h, original, original, changed, changed, original, revoked, revoked, changed)
    assert len(h.events_of(OrderFilled)) == 1
    assert int(h.order.filled_qty) == 20
    a, b = h.notices
    assert a.account_id == ACCOUNT_ID
    assert a.instrument_id == h.order.instrument_id and a.client_order_id == h.order.client_order_id
    assert a.trade_id.value == "9001" and a.venue_order_id.value == "555"
    assert a.status == "CHANGED" and a.quantity == Decimal("15.5") and a.price == Decimal("298.7612")
    assert a.ts_event == 1718400003123000000
    assert b.status == "CANCELLED" and b.quantity is None and b.price is None
    assert h.client._schedule_account_refresh.call_count == 3


def test_delivery_tracking_handles_async_engine_and_reconciled_order(h):
    h.accept(h.order)
    h.client.generate_order_filled = MagicMock()
    send(h, notice(h), notice(h, CHANGE), notice(h, CANCEL), notice(h))
    assert h.order.filled_qty == 0
    h.client.generate_order_filled.assert_called_once()
    assert [x.status for x in h.notices] == ["CHANGED", "CANCELLED"]


def test_cached_trade_ids_prevent_duplicate_after_local_window_expiry(h):
    h.accept(h.order)
    send(h, notice(h))
    h.client._fill_versions.clear()
    send(h, notice(h), notice(h, CANCEL, TIME + 1))
    assert len(h.events_of(OrderFilled)) == 1
    assert [x.status for x in h.notices] == ["CANCELLED"]


def test_failed_delivery_and_invalid_push_do_not_poison_valid_replay(h):
    h.accept(h.order)
    handler = h.client.generate_order_filled
    h.client.generate_order_filled = MagicMock(side_effect=RuntimeError("temporary dispatch failure"))
    send(h, notice(h))
    h.client.generate_order_filled = handler
    send(h, notice(h, qty=True), notice(h, price=float("inf")), notice(h, status=89))
    assert not h.events
    send(h, notice(h))
    assert len(h.events_of(OrderFilled)) == 1


@pytest.mark.parametrize("invalid", ["environment", "account", "market", "security", "side"])
def test_unrelated_early_revocation_does_not_cancel_a_valid_fill(h, invalid):
    msg = notice(h, CANCEL, TIME + 5)
    if invalid == "environment":
        msg["trd_env"] = 0
    elif invalid == "account":
        msg["acc_id"] += 1
    elif invalid == "market":
        msg["trd_market"] = 77
    elif invalid == "security":
        msg["fill"]["code"] = "00941"
    else:
        msg["fill"]["trd_side"] = 2
    send(h, notice(h), msg)
    map_order(h)
    send(h, msg)
    assert len(h.events_of(OrderFilled)) == 1
    assert not h.notices


def test_extended_only_ids_round_trip_for_push_and_snapshot(h):
    h.accept(h.order, venue_order_id="EX555")
    raw = notice(h, fill_id="0", order_id=None)
    send(h, raw)
    (fill,) = h.events_of(OrderFilled)
    assert fill.venue_order_id.value == "EX555" and fill.trade_id.value == "FEX9001"
    h.rust.get_order_fill_list.return_value = [raw["fill"]]
    reports = h.run(
        h.client.generate_fill_reports(
            SimpleNamespace(instrument_id=h.order.instrument_id, venue_order_id=VenueOrderId("EX555"))
        )
    )
    assert reports[0].trade_id == fill.trade_id and reports[0].venue_order_id == fill.venue_order_id
    assert reports[0].client_order_id == h.order.client_order_id


@pytest.mark.parametrize("status", [CHANGE, CANCEL])
def test_reconciliation_breaks_equal_timestamp_ties_like_live_pushes(h, status):
    h.rust.get_order_fill_list.return_value = [notice(h)["fill"], notice(h, status)["fill"], notice(h)["fill"]]
    rows = h.run(
        h.client.generate_fill_reports(SimpleNamespace(instrument_id=h.order.instrument_id, venue_order_id=None))
    )
    if status == CHANGE:
        assert [str(r.last_qty) for r in rows] == ["15.5"]
    else:
        assert rows == []
    assert not h.events and not h.notices


@pytest.mark.parametrize("early_first", [True, False])
@pytest.mark.parametrize("status", [CANCEL, CHANGE])
def test_uncertain_submission_merges_deal_snapshot_with_early_pushes_before_delivery(h, early_first, status):
    original = notice(h)
    newer = notice(h, status, TIME + 1)
    early, snapshot = (original, newer) if early_first else (newer, original)
    send(h, early)
    assert not h.events
    h.rust.get_order_list.return_value = [
        h.order_push(remark=h.order.client_order_id.value, status=10, fill_qty=15.5, fill_avg_price=298.7612)["order"]
    ]
    h.rust.get_order_fill_list.return_value = [snapshot["fill"]]
    assert h.run(h.client._lookup_confirmation(h.order, 1))
    assert not h.notices and not h.client._early_fills
    assert [str(e.last_qty) for e in h.events_of(OrderFilled)] == ([] if status == CANCEL else ["15.5"])
    h.rust.place_order.assert_not_called()


def test_known_deals_in_confirmation_snapshot_do_not_consume_early_buffer_capacity(h, monkeypatch):
    from futu_opend_nt import execution

    monkeypatch.setattr(execution, "_EARLY_FILL_LIMIT", 1)
    h.rust.get_order_list.return_value = [
        h.order_push(remark=h.order.client_order_id.value, status=10, fill_qty=40.0, fill_avg_price=299.8)["order"]
    ]
    h.rust.get_order_fill_list.return_value = [notice(h, fill_id=1)["fill"], notice(h, fill_id=2)["fill"]]
    assert h.run(h.client._lookup_confirmation(h.order, 1))
    assert int(h.order.filled_qty) == 40
    assert [e.trade_id.value for e in h.events_of(OrderFilled)] == ["1", "2"]
