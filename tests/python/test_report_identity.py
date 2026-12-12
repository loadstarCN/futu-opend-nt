"""Venue order IDs anchor both live and historical reports."""

from types import SimpleNamespace

import pytest
from nautilus_trader.model.events import OrderFilled
from nautilus_trader.model.identifiers import ClientOrderId, VenueOrderId

from futu_opend_nt import FutuFillRevision, FutuInstrumentProvider
from futu_opend_nt.common import futu_security_to_instrument_id
from futu_opend_nt.constants import FUTU_FILL_STATUS_CHANGED, FUTU_ORDER_STATUS_FILLED_PART
from futu_opend_nt.parsing.market_data import parse_futu_trade_tick
from futu_opend_nt.parsing.orders import client_order_id_from_remark, venue_id_value
from tests.python.test_execution import HK_INSTRUMENT, Harness
from tests.python.test_execution_boundaries import foreign_order


@pytest.fixture
def h():
    h = Harness()
    h.client._trd_env = 1
    try:
        yield h
    finally:
        h.run(h.client._disconnect())
        h.run(h.loop.shutdown_default_executor())
        h.loop.close()


def query(client=None, venue=None):
    return SimpleNamespace(
        instrument_id=HK_INSTRUMENT.id,
        client_order_id=ClientOrderId(client) if client else None,
        venue_order_id=VenueOrderId(venue) if venue else None,
    )


@pytest.mark.parametrize("remark", [None, "", "stale", "O-2", "O-1", " O-1", "x" * 65])
def test_bound_order_overrides_edited_or_missing_remark_without_mutating_source(h, remark):
    original = h.add_limit_order()
    other = h.add_limit_order("O-2")
    h.accept(original, "555")
    h.accept(other, "666")
    row = h.order_push(remark=remark)["order"]
    h.rust.get_order_list.return_value = [row]
    (report,) = h.run(h.client.generate_order_status_reports(query()))
    assert report.client_order_id == original.client_order_id
    for cmd in (query("O-1"), query(venue="555"), query("O-1", "555")):
        single = h.run(h.client.generate_order_status_report(cmd))
        assert single.client_order_id == original.client_order_id and single.venue_order_id == original.venue_order_id
    assert h.run(h.client.generate_order_status_report(query("O-2", "555"))) is None
    assert h.run(h.client.generate_order_status_report(query("OTHER", "555"))) is None
    assert row["remark"] == remark
    assert not h.events and h.cache.venue_order_id(other.client_order_id) == other.venue_order_id


@pytest.mark.parametrize("field,bad", [("trd_side", 2), ("code", "09988"), ("sec_market", 2)])
def test_bound_id_cannot_attach_foreign_side_or_security(h, field, bad):
    h.accept(h.add_limit_order())
    h.rust.get_order_list.return_value = [dict(h.order_push()["order"], **{field: bad})]
    h.rust.get_order_fill_list.return_value = [dict(h.fill_push()["fill"], **{field: bad})]
    assert h.run(h.client.generate_order_status_reports(query())) == []
    assert h.run(h.client.generate_order_status_report(query(venue="555"))) is None
    assert h.run(h.client.generate_fill_reports(query())) == []


def test_cached_account_ownership_applies_to_fills_and_orders(h):
    other = foreign_order(h)
    h.rust.get_order_list.return_value = [h.order_push(111, remark=other.client_order_id.value)["order"]]
    h.rust.get_order_fill_list.return_value = [h.fill_push(order_id=111)["fill"]]
    assert h.run(h.client.generate_order_status_reports(query())) == []
    assert h.run(h.client.generate_fill_reports(query())) == []
    assert not h.events


def test_duplicated_remark_cannot_bind_either_order_before_acknowledgment(h):
    local = h.add_limit_order()
    h.rust.get_order_list.return_value = [h.order_push(key, remark="O-1")["order"] for key in [555, 666]]
    assert h.run(h.client.generate_order_status_report(query("O-1"))) is None
    reports = h.run(h.client.generate_order_status_reports(query()))
    assert [(it.venue_order_id.value, it.client_order_id) for it in reports] == [("555", None), ("666", None)]
    assert h.cache.venue_order_id(local.client_order_id) is None
    h.accept(local, "666")
    assert h.run(h.client.generate_order_status_report(query("O-1"))).venue_order_id == VenueOrderId("666")
    reports = h.run(h.client.generate_order_status_reports(query()))
    assert [it.client_order_id for it in reports] == [None, local.client_order_id]


def test_manual_remark_does_not_create_a_client_order_id_in_mass_reconciliation(h):
    h.rust.get_order_list.return_value = [h.order_push(555, remark="manual")["order"]]
    (report,) = h.run(h.client.generate_order_status_reports(query()))
    assert report.client_order_id is None
    assert h.run(h.client.generate_order_status_report(query("manual"))).venue_order_id == VenueOrderId("555")


def test_explicit_id_conflict_without_local_cache_is_not_a_match(h):
    h.rust.get_order_list.return_value = [h.order_push(555, remark="different")["order"]]
    assert h.run(h.client.generate_order_status_report(query("O-1", "555"))) is None
    assert h.run(h.client.generate_order_status_report(query())) is None


@pytest.mark.parametrize("submitted", [True, False])
def test_read_only_lookup_never_indexes_a_remark_or_claims_an_unsubmitted_order(h, submitted):
    local = h.add_limit_order(submitted=submitted)
    h.rust.get_order_list.return_value = [h.order_push(555, remark="O-1")["order"]]
    result = h.run(h.client.generate_order_status_report(query("O-1")))
    if submitted:
        assert result.client_order_id == local.client_order_id
    else:
        assert result is None
    assert h.cache.venue_order_id(local.client_order_id) is None
    assert h.cache.client_order_id(VenueOrderId("555")) is None


@pytest.mark.parametrize("bad", [True, False, -1, 2**64, 1.0, [], "x\x00", " x", "x\n", "x\u200b"])
def test_malformed_identifiers_are_not_coerced_or_trimmed(bad):
    assert venue_id_value(bad) is None
    assert client_order_id_from_remark(bad) is None


def test_only_ascii_identifiers_reach_native_constructors():
    at_limit = "X" * 64
    assert client_order_id_from_remark(at_limit) == ClientOrderId(at_limit)
    assert client_order_id_from_remark(at_limit + "y") is None
    assert client_order_id_from_remark("手工委托") is None
    assert venue_id_value("成交一") is None


@pytest.mark.parametrize("remark", ["手工委托", "设定止盈", "order\x00id", "x" * 65])
def test_external_unicode_remarks_are_never_interpreted_as_order_ids(h, remark):
    row = h.order_push(remark=remark)
    h.client._handle_push_order(dict(row, trd_env=1))
    h.rust.get_order_list.return_value = [row["order"]]
    (report,) = h.run(h.client.generate_order_status_reports(query()))
    assert report.client_order_id is None and report.venue_order_id == VenueOrderId("555")
    assert not h.events


def test_long_fill_ids_are_stable_across_live_history_and_revision(h):
    order = h.add_limit_order()
    h.accept(order)
    ids = ["X" * 36, "F" * 64 + "1", "F" * 64 + "2"]
    raw = [dict(h.fill_push(qty=10)["fill"], fill_id=None, fill_id_ex=value) for value in ids]
    for row in raw:
        h.client._handle_push_fill(dict(trd_env=1, acc_id=h.client._acc_id, fill=row))
    h.rust.get_order_fill_list.return_value = raw
    reports = h.run(h.client.generate_fill_reports(query()))
    values = [report.trade_id.value for report in reports]
    assert values == [event.trade_id.value for event in h.events_of(OrderFilled)]
    assert len(set(values)) == 3 and values[0] == ids[0]
    assert all(len(value) <= 36 for value in values)
    notices = []
    h.msgbus.subscribe(topic=FutuFillRevision.TOPIC, handler=notices.append)
    changed = dict(raw[-1], status=FUTU_FILL_STATUS_CHANGED, price=299.5, update_timestamp=1718400010)
    h.client._handle_push_fill(dict(trd_env=1, acc_id=h.client._acc_id, fill=changed))
    assert [notice.trade_id.value for notice in notices] == values[-1:]
    assert int(order.filled_qty) == 30


def test_cumulative_fill_id_stays_within_native_width_at_uint64_boundary(h):
    h.client._trd_env = 0
    qty, key = 1234567.12345, 2**64 - 1
    order = h.add_limit_order(qty=2000000)
    h.accept(order, str(key))
    push = h.order_push(order_id=key, qty=2000000, fill_qty=qty, fill_avg_price=1, status=FUTU_ORDER_STATUS_FILLED_PART)
    h.client._handle_push_order(push)
    h.client._handle_push_order(push)
    (event,) = h.events_of(OrderFilled)
    assert len(event.trade_id.value) <= 36 and float(order.filled_qty) == pytest.approx(qty)


@pytest.mark.parametrize("filters", [
    {"venues": ["港股"]}, {"venues": ["NUL\x00"]}, {"option_chains": [{"instrument_id": "00700.香港"}]},
])
def test_invalid_filter_cannot_reach_native_venue_construction(h, filters):
    provider = FutuInstrumentProvider(h.rust)
    with pytest.raises(ValueError, match="Invalid"):
        h.run(provider.load_all_async(filters))
    h.rust.get_option_chain.assert_not_called()


@pytest.mark.parametrize("bad", ["\x00AAPL", " ", "X\n", None, False])
def test_unsafe_symbols_are_not_truncated_by_c_string_conversion(bad):
    with pytest.raises(ValueError, match="code"):
        futu_security_to_instrument_id(1, bad)


@pytest.mark.parametrize("bad", ["成交", True, 2**63, -2**63 - 1])
def test_invalid_ticker_sequence_is_dropped_before_construction(bad):
    assert parse_futu_trade_tick(dict(price=100, volume=1, sequence=bad), HK_INSTRUMENT.id, 123) is None
