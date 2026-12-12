"""Broker fills, positions and order snapshots may be finer than the order increment."""

from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace

import pytest
from nautilus_trader.model.enums import PositionSide
from nautilus_trader.model.events.order import OrderFilled

from futu_opend_nt.parsing.orders import (
    parse_futu_fill_to_report,
    parse_futu_order_to_report,
    parse_futu_position_to_report,
)
from tests.python.fake_opend import FakeOpenD, f_bytes, f_double, f_str, f_varint
from tests.python.test_execution import ACC_ID, ACCOUNT_ID, US_INSTRUMENT, Harness

IID = US_INSTRUMENT.id
LABEL = "2026-05-04 09:30:00.123"
SECONDS = int(datetime(2026, 5, 4, 13, 30, tzinfo=UTC).timestamp())
TS = SECONDS * 10**9 + 123000000


@pytest.fixture
def h():
    h = Harness()
    h.client._trd_env = 1
    h.client._schedule_account_refresh = lambda: None
    yield h
    h.run(h.loop.shutdown_default_executor())
    h.loop.close()


def fill(h, qty=1.58, **kwargs):
    row = dict(
        h.fill_push(qty=qty, price=150.1234)["fill"],
        code="AAPL",
        sec_market=2,
        create_timestamp=None,
        create_time=LABEL,
    )
    row.update(kwargs)
    return row


def order(h):
    return h.order_push(
        code="AAPL",
        sec_market=2,
        qty=4.41,
        fill_qty=1.58,
        fill_avg_price=150.1234,
        price=150.125,
        create_time=LABEL,
        update_time="2026-05-04 09:30:01.123",
        create_timestamp=None,
        update_timestamp=None,
    )["order"]


@pytest.mark.parametrize("qty", [0.31, 1.58, 1.000001])
@pytest.mark.parametrize("epoch", [False, True])
def test_live_and_reconciled_fill_preserve_the_same_price_quantity_and_time(h, qty, epoch):
    local = h.add_limit_order(instrument=US_INSTRUMENT, qty=5)
    h.accept(local)
    row = fill(h, qty, create_timestamp=SECONDS + 0.123 if epoch else None)
    h.client._handle_push_fill({"trd_env": 1, "acc_id": ACC_ID, "fill": row})
    (event,) = h.events_of(OrderFilled)
    report = parse_futu_fill_to_report(row, ACCOUNT_ID, US_INSTRUMENT)
    assert str(event.last_px) == str(report.last_px) == "150.1234"
    assert event.last_qty.as_decimal() == report.last_qty.as_decimal() == Decimal(str(qty))
    assert event.ts_event == report.ts_event == TS
    assert local.filled_qty.as_decimal() == Decimal(str(qty))


def test_order_fractions_timestamps_and_market_local_updates(h):
    row = order(h)
    report = parse_futu_order_to_report(row, ACCOUNT_ID, US_INSTRUMENT)
    assert report.quantity.as_decimal() == Decimal("4.41")
    assert report.filled_qty.as_decimal() == Decimal("1.58")
    assert report.price.as_decimal() == Decimal("150.125")
    assert report.ts_accepted == TS
    assert report.ts_last == TS + 10**9


@pytest.mark.parametrize("average", [None, 0, -1, float("nan"), float("inf"), True])
def test_snapshot_cannot_infer_an_execution_without_a_confirmed_average(h, average):
    row = dict(order(h), order_status=10, fill_avg_price=average)
    with pytest.raises(ValueError, match="average execution"):
        parse_futu_order_to_report(row, ACCOUNT_ID, US_INSTRUMENT)


@pytest.mark.parametrize("values", [
    {"qty": 0}, {"fill_qty": 10}, {"order_status": 11}, {"order_status": 14, "fill_qty": 0},
    {"order_status": 15}, {"order_status": 3}, {"order_status": 10, "fill_qty": 4.41},
    {"order_status": 12, "fill_qty": None}, {"order_status": -1}, {"order_status": 80},
    {"order_type": 999}, {"time_in_force": 9},
])
def test_snapshot_refuses_ambiguous_constraints_and_contradictory_fills(h, values):
    with pytest.raises(ValueError, match="OpenD"):
        parse_futu_order_to_report(dict(order(h), **values), ACCOUNT_ID, US_INSTRUMENT)


def test_unfilled_order_does_not_report_stale_average(h):
    row = dict(order(h), fill_qty=0)
    assert parse_futu_order_to_report(row, ACCOUNT_ID, US_INSTRUMENT).avg_px is None


@pytest.mark.parametrize("side", [-1, 2, None, True])
def test_nonzero_position_with_unknown_side_is_not_a_long_position(side):
    row = {"code": "AAPL", "sec_market": 2, "qty": 123, "position_side": side}
    with pytest.raises(ValueError, match="position side"):
        parse_futu_position_to_report(row, ACCOUNT_ID, US_INSTRUMENT)
    row["qty"] = 0.0
    report = parse_futu_position_to_report(row, ACCOUNT_ID, US_INSTRUMENT)
    assert report.position_side == PositionSide.FLAT


def test_local_labels_participate_in_order_and_fill_history_time_filters(h):
    current = datetime.fromtimestamp(SECONDS, UTC).replace(microsecond=123000)
    h.rust.get_history_order_fill_list.return_value = [fill(h)]
    h.rust.get_order_fill_list.return_value = []
    h.rust.get_history_order_list.return_value = [order(h)]
    h.rust.get_order_list.return_value = []
    command = SimpleNamespace(instrument_id=IID, venue_order_id=None, start=current, end=current)
    fills = h.run(h.client.generate_fill_reports(command))
    assert len(fills) == 1 and fills[0].ts_event == TS
    command.start = command.end = current.replace(second=1)
    reports = h.run(h.client.generate_order_status_reports(command))
    assert len(reports) == 1 and reports[0].ts_last == TS + 10**9


@pytest.mark.parametrize(
    ("qty", "side"), [(0.31, PositionSide.LONG), (-1.58, PositionSide.SHORT), (0.0, PositionSide.FLAT)]
)
def test_signed_position_preserves_fractional_absolute_quantity(qty, side):
    row = {"code": "AAPL", "sec_market": 2, "qty": qty}
    report = parse_futu_position_to_report(row, ACCOUNT_ID, US_INSTRUMENT)
    assert report.quantity.as_decimal() == Decimal(str(abs(qty)))
    assert report.position_side == side


@pytest.mark.parametrize(
    ("avg", "cost", "expected"),
    [(151.2467, 150.0, Decimal("151.2467")), (None, 150.0, Decimal(150)), (None, None, None), (0.0, 150.0, Decimal(0))],
)
def test_diluted_cost_is_not_an_open_average(avg, cost, expected):
    row = {
        "code": "AAPL",
        "sec_market": 2,
        "qty": 1,
        "average_cost_price": avg,
        "cost_price": cost,
        "diluted_cost_price": 80.6,
    }
    assert parse_futu_position_to_report(row, ACCOUNT_ID, US_INSTRUMENT).avg_px_open == expected


@pytest.mark.parametrize(
    ("field", "bad"),
    [("qty", -0.2), ("qty", float("inf")), ("qty", True), ("price", -1.0), ("price", float("nan")), ("price", 0)],
)
def test_invalid_fill_cannot_turn_into_a_positive_report(h, field, bad):
    row = fill(h)
    row[field] = bad
    with pytest.raises(ValueError):
        parse_futu_fill_to_report(row, ACCOUNT_ID, US_INSTRUMENT)


def test_wire_position_cost_fields_are_independent():
    client = pytest.importorskip("futu_opend_nt._rust").PyFutuClient()
    server = FakeOpenD().start()
    header = f_varint(1, 1) + f_varint(2, ACC_ID) + f_varint(3, 2)
    position = (
        f_varint(1, 901)
        + f_varint(2, 0)
        + f_str(3, "AAPL")
        + f_str(4, "Apple")
        + f_double(5, 1.58)
        + f_double(6, 1.58)
        + f_double(7, 155.5)
        + f_double(8, 150.0)
        + f_double(9, 245.69)
        + f_double(10, 8.69)
        + f_varint(12, 2)
        + f_double(32, 110.1)
        + f_double(33, 151.2467)
    )
    server.handlers[2102] = lambda _: f_varint(1, 0) + f_bytes(4, f_bytes(1, header) + f_bytes(2, position))
    try:
        client.connect("127.0.0.1", server.port, "cost-basis", 100, request_timeout_secs=2)
        (row,) = client.get_position_list(1, ACC_ID, 2)
        assert row["average_cost_price"] == 151.2467
        assert row["diluted_cost_price"] == 110.1
        assert row["cost_price"] == 150.0
        report = parse_futu_position_to_report(row, ACCOUNT_ID, US_INSTRUMENT)
        assert report.avg_px_open == Decimal("151.2467")
        assert str(report.quantity) == "1.58"
    finally:
        client.disconnect()
        server.stop()
