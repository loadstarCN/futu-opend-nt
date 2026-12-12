"""Atomic spread execution against a real Nautilus cache, with no broker connection."""

import asyncio
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from nautilus_trader.model.enums import OrderSide, OrderStatus, TimeInForce
from nautilus_trader.model.events import (
    OrderAccepted,
    OrderCanceled,
    OrderCancelRejected,
    OrderFilled,
    OrderModifyRejected,
    OrderRejected,
    OrderUpdated,
)
from nautilus_trader.model.identifiers import ClientOrderId, InstrumentId, VenueOrderId, new_generic_spread_id
from nautilus_trader.model.instruments import OptionContract, OptionSpread
from nautilus_trader.model.objects import Price, Quantity
from nautilus_trader.test_kit.stubs.execution import TestExecStubs

from futu_opend_nt.constants import (
    FUTU_ORDER_STATUS_CANCELLED_ALL,
    FUTU_ORDER_STATUS_CANCELLED_PART,
    FUTU_ORDER_STATUS_FILLED_ALL,
    FUTU_ORDER_STATUS_FILLED_PART,
    FUTU_ORDER_STATUS_SUBMITTED,
)
from futu_opend_nt.parsing.combo import spread_legs
from futu_opend_nt.providers import FutuInstrumentProvider
from tests.python.fake_opend import (
    FakeOpenD,
    f_bytes,
    f_double,
    f_str,
    f_varint,
    global_state_response,
    init_connect_response,
)
from tests.python.test_data_live import Harness as DataHarness
from tests.python.test_execution import ACC_ID, STRATEGY_ID, TRADER_ID, Harness

LOW, MID, HIGH = ("AAPL270115C195000", "AAPL270115C200000", "AAPL270115C205000")
BUTTERFLY = [(LOW, 1), (MID, -2), (HIGH, 1)]
BOX = [(LOW, 1), (HIGH, -1), ("AAPL270115P195000", -1), ("AAPL270115P205000", 1)]
EX_ID = "FH1C79E90941477000"


def spread_id(legs=BUTTERFLY, venue="NASDAQ"):
    return new_generic_spread_id([(InstrumentId.from_str(f"{code}.{venue}"), ratio) for code, ratio in legs])


def static_info(code):
    return dict(
        market=11,
        code=code,
        lot_size=100,
        sec_type=8,
        option_type=1 if code[10] == "C" else 2,
        option_owner_code="AAPL",
        option_owner_market=11,
        strike_price=int(code[11:]) / 1000,
        strike_timestamp=1800043200.0,
        strike_time="2027-01-15",
    )


@pytest.fixture
def h():
    harness = Harness()
    harness.rust.server_version.return_value = 1009
    harness.rust.place_combo_order.return_value = {"order_id_ex": EX_ID}
    yield harness
    harness.run(harness.client._disconnect())
    harness.loop.close()


def load_spread(h, legs=BUTTERFLY):
    iid = spread_id(legs)
    h.rust.get_static_info.return_value = [static_info(code) for code, _ in legs]
    provider = FutuInstrumentProvider(h.rust)
    h.run(provider.load_async(iid))
    for instrument in provider.list_all():
        h.cache.add_instrument(instrument)
    return h.cache.instrument(iid)


def order_for(h, spread, side=OrderSide.BUY, qty="3", price="1.25", market=False, **kwargs):
    factory = TestExecStubs.market_order if market else TestExecStubs.limit_order
    if not market:
        kwargs["price"] = Price.from_str(price)
    order = factory(
        instrument=spread,
        order_side=side,
        trader_id=TRADER_ID,
        strategy_id=STRATEGY_ID,
        client_order_id=ClientOrderId("COMBO-1"),
        quantity=Quantity.from_str(qty),
        time_in_force=kwargs.pop("time_in_force", TimeInForce.DAY),
        **kwargs,
    )
    h.cache.add_order(order)
    h.run(h.client._submit_order(SimpleNamespace(order=order)))
    return order


def push(h, legs=BUTTERFLY, side=OrderSide.BUY, status=FUTU_ORDER_STATUS_SUBMITTED, **changes):
    # Broker strategy symbols need not resemble Nautilus IDs. Legs may be reordered.
    row = dict(
        code="BROKER-COMBO",
        trd_side=0,
        order_id_ex=EX_ID,
        strategy_type=9,
        sec_market=2,
        trd_market=2,
        qty=3.0,
        price=1.25 if side == OrderSide.BUY else -1.25,
        combo_legs=[
            dict(market=11, code=code, trd_side=1 if (r > 0) == (side == OrderSide.BUY) else 2, qty_ratio=abs(r))
            for code, r in reversed(legs)
        ],
    )
    row.update(changes)
    return h.order_push(order_id=0, remark="COMBO-1", status=status, **row)


def test_provider_loads_unique_contracts_and_spreads(h):
    provider = FutuInstrumentProvider(h.rust)
    expected = {code for code, _ in BUTTERFLY + BOX}
    h.rust.get_static_info.return_value = [static_info(code) for code in expected]
    h.run(provider.load_ids_async([spread_id(), spread_id(BOX), InstrumentId.from_str(LOW + ".NASDAQ")]))
    h.rust.get_static_info.assert_called_once()
    batch = h.rust.get_static_info.call_args.args[0]
    assert set(batch) == {(11, code) for code in expected}
    assert len(batch) == 5
    for legs in (BUTTERFLY, BOX):
        spread = provider.find(spread_id(legs))
        assert isinstance(spread, OptionSpread)
        assert spread.underlying == "AAPL" and spread.multiplier == 100
        assert spread.expiration_ns == 1800043200_000_000_000
        assert all(isinstance(provider.find(leg), OptionContract) for leg, _ in spread.legs())


def test_dynamic_spread_request_publishes_contracts_before_spread():
    h = DataHarness()
    try:
        h.rust.get_static_info.return_value = [static_info(code) for code, _ in BUTTERFLY]
        h.client._handle_instrument = lambda spread, *_: h.data.append(spread)
        h.run(h.client._request_instrument(MagicMock(instrument_id=spread_id())))
        assert [instrument.id for instrument in h.data] == [leg for leg, _ in spread_legs(spread_id())] + [spread_id()]
    finally:
        h.loop.close()


def test_prebuilt_spread_cannot_bypass_contract_checks(h):
    provider = FutuInstrumentProvider(h.rust)
    h.rust.get_static_info.return_value = [static_info(code) for code, _ in BUTTERFLY]
    h.run(provider.load_async(spread_id()))
    spread = provider.find(spread_id())
    h.cache.add_instrument(spread)
    order = order_for(h, spread)
    assert order.status == OrderStatus.REJECTED
    h.rust.place_combo_order.assert_not_called()
    h.rust.place_order.assert_not_called()


@pytest.mark.parametrize("change", [None, {"lot_size": 10}, {"option_owner_code": "MSFT"}, {"sec_type": 3}])
def test_provider_never_fabricates_missing_or_incompatible_legs(h, change):
    provider = FutuInstrumentProvider(h.rust)
    rows = [static_info(LOW), static_info(MID)]
    if change:
        rows.append(
            dict(code=HIGH, market=11, sec_type=3) if "sec_type" in change else dict(static_info(HIGH), **change)
        )
    h.rust.get_static_info.return_value = rows
    h.run(provider.load_async(spread_id()))
    assert provider.find(spread_id()) is None


@pytest.mark.parametrize(
    "invalid",
    [
        f"(1){LOW}.NASDAQ",
        f"(1){LOW}___(0){MID}.NASDAQ",
        f"(1){LOW}___(1){LOW}.NASDAQ",
        f"(1.5){LOW}___(1){MID}.NASDAQ",
        "(1)A___(1)B___(1)C___(1)D___(1)E.NYSE",
        "(1)A___((1))B.HKEX",
    ],
)
def test_reject_invalid_leg_sets(invalid):
    with pytest.raises(ValueError):
        spread_legs(InstrumentId.from_str(invalid))


@pytest.mark.parametrize(
    ("legs", "side"),
    [
        (BUTTERFLY[:2], OrderSide.BUY),
        (BUTTERFLY, OrderSide.BUY),
        (BOX, OrderSide.SELL),
    ],
)
def test_atomic_combo_submits_exactly_once(h, legs, side):
    order = order_for(h, load_spread(h, legs), side)
    assert order.status == OrderStatus.SUBMITTED
    directed = [
        (11, code, 1 if (signed > 0) == (side == OrderSide.BUY) else 2, abs(signed)) for code, signed in sorted(legs)
    ]
    h.rust.place_combo_order.assert_called_once_with(
        0,
        ACC_ID,
        2,
        directed,
        3.0,
        1.25 if side == OrderSide.BUY else -1.25,
        "COMBO-1",
    )
    h.rust.place_order.assert_not_called()
    assert h.cache.venue_order_id(order.client_order_id) == VenueOrderId(EX_ID)
    h.client._handle_push_order(push(h, legs, side))
    assert order.status == OrderStatus.ACCEPTED
    assert len(h.events_of(OrderAccepted)) == 1


@pytest.mark.parametrize(
    "options",
    [
        {"real": True},
        {"market": True},
        {"time_in_force": TimeInForce.GTC},
        {"qty": "0.5"},
        {"reduce_only": True},
        {"tags": ["FUTU_RTH:1"]},
        {"tags": ["FUTU_SESSION:RTH"]},
        {"post_only": True},
        {"unauthorized": True},
    ],
)
def test_unsupported_combos_never_reach_either_place_method(h, options):
    options = dict(options)
    if options.pop("real", False):
        h.client._trd_env = 1
    if options.pop("unauthorized", False):
        h.client._trd_market_auth_list = [1]
    order = order_for(h, load_spread(h), **options)
    assert order.status == OrderStatus.REJECTED
    h.rust.place_order.assert_not_called()
    h.rust.place_combo_order.assert_not_called()


@pytest.mark.parametrize("account_type", [1, 2, 3, 4])
def test_discovery_distinguishes_option_and_stock_simulation_accounts(h, account_type):
    h.client._trd_market = 2
    h.rust.get_acc_list.return_value = [
        dict(acc_id=ACC_ID, trd_env=0, trd_market_auth_list=[2], acc_type=1, sim_acc_type=account_type)
    ]
    h.run(h.client._discover_account())
    order = order_for(h, load_spread(h))
    if account_type in (2, 4):
        assert order.status == OrderStatus.SUBMITTED
        h.rust.place_combo_order.assert_called_once()
    else:
        assert order.status == OrderStatus.REJECTED
        h.rust.place_combo_order.assert_not_called()
    h.rust.place_order.assert_not_called()


@pytest.mark.parametrize("side", [OrderSide.BUY, OrderSide.SELL])
def test_combo_cumulative_fills_and_reports_keep_net_prices(h, side):
    order = order_for(h, load_spread(h), side)
    sign = 1 if side == OrderSide.BUY else -1
    for qty, avg in [(1, 0.0), (1, 0.0), (2, -0.1), (1, 0.0), (3, 0.2), (3, 0.2)]:
        data = push(
            h,
            side=side,
            status=FUTU_ORDER_STATUS_FILLED_ALL if qty == 3 else FUTU_ORDER_STATUS_FILLED_PART,
            fill_qty=qty,
            fill_avg_price=sign * avg,
        )
        h.client._handle_push_order(data)
    fills = h.events_of(OrderFilled)
    assert [float(e.last_qty) for e in fills] == [1, 1, 1]
    assert [float(e.last_px) for e in fills] == [0.0, -0.2, 0.8]
    assert all(e.venue_order_id.value == EX_ID and e.instrument_id == order.instrument_id for e in fills)
    assert order.status == OrderStatus.FILLED
    h.rust.get_order_list.return_value = [data["order"]]
    request = SimpleNamespace(
        client_order_id=order.client_order_id, venue_order_id=VenueOrderId(EX_ID), instrument_id=None
    )
    report = h.run(h.client.generate_order_status_report(request))
    assert report.venue_order_id == order.venue_order_id
    assert report.order_side == side and report.instrument_id == order.instrument_id
    assert float(report.avg_px) == 0.2 and float(report.price) == 1.25
    assert report.filled_qty == 3
    assert len(h.run(h.client.generate_order_status_reports(request))) == 1
    request.instrument_id = InstrumentId.from_str(LOW + ".NASDAQ")
    assert h.run(h.client.generate_order_status_reports(request)) == []


def test_combo_wrong_leg_or_side_cannot_claim_remark(h):
    h.rust.place_combo_order.return_value = {}
    h.rust.get_order_list.return_value = []
    order = order_for(h, load_spread(h))
    for invalid in [push(h, BOX), push(h, side=OrderSide.SELL), push(h, sec_market=1), push(h, combo_legs=[])]:
        h.client._handle_push_order(invalid)
    assert h.cache.venue_order_id(order.client_order_id) is None
    assert not h.events_of(OrderAccepted)


def test_combo_missing_response_reconciles_by_extended_id_without_resubmission(h):
    h.rust.place_combo_order.side_effect = ConnectionError("timeout")
    h.rust.get_order_list.return_value = [
        push(h, BOX, order_id_ex="OTHER")["order"],
        push(h)["order"],
    ]
    order = order_for(h, load_spread(h))
    assert order.status == OrderStatus.ACCEPTED and order.venue_order_id.value == EX_ID
    h.rust.place_combo_order.assert_called_once()
    h.rust.place_order.assert_not_called()
    assert not h.events_of(OrderRejected)


@pytest.mark.parametrize("ack", [EX_ID, "DIFFERENT-ID", None])
def test_push_before_ack_cannot_be_rebound_or_rejected(h, ack):
    async def deliver():
        h.client._handle_push_order(push(h))

    def early_push(*args):
        asyncio.run_coroutine_threadsafe(deliver(), h.loop).result(timeout=3)
        if ack is None:
            raise RuntimeError("late error")
        return {"order_id_ex": ack}

    h.rust.place_combo_order.side_effect = early_push
    order = order_for(h, load_spread(h))
    assert order.status == OrderStatus.ACCEPTED
    assert h.cache.venue_order_id(order.client_order_id) == VenueOrderId(EX_ID)
    assert h.cache.client_order_id(VenueOrderId("DIFFERENT-ID")) is None
    h.rust.get_order_list.return_value = [push(h, order_id_ex="DIFFERENT-ID")["order"]]
    assert h.run(h.client.generate_order_status_reports(SimpleNamespace(instrument_id=None))) == []
    assert len(h.events_of(OrderAccepted)) == 1
    assert not h.events_of(OrderRejected)


@pytest.mark.parametrize(
    "change",
    [
        {"qty": 1.5},
        {"qty": 0},
        {"fill_qty": 0.5},
        {"fill_qty": -1},
        {"fill_qty": 4},
        {"fill_qty": 1, "fill_avg_price": None},
        {"price": float("nan")},
        {"fill_avg_price": float("inf")},
        {"order_id_ex": "0"},
        {"order_id_ex": " BAD-ID "},
        {"combo_legs": [None, None]},
    ],
)
def test_invalid_combo_rows_cannot_claim_or_break_other_reports(h, change):
    h.rust.place_combo_order.return_value = {}
    h.rust.get_order_list.return_value = []
    order = order_for(h, load_spread(h))
    bad = push(h, **change)
    h.client._handle_push_order(bad)
    assert h.cache.venue_order_id(order.client_order_id) is None
    h.rust.get_order_list.return_value = [bad["order"], push(h)["order"]]
    reports = h.run(h.client.generate_order_status_reports(SimpleNamespace(instrument_id=None)))
    assert [r.venue_order_id.value for r in reports] == [EX_ID]


def test_recovery_uses_most_complete_valid_snapshot_across_markets(h):
    order = order_for(h, load_spread(h))
    stale = push(h, status=FUTU_ORDER_STATUS_FILLED_PART, fill_qty=1, fill_avg_price=0.0)["order"]
    latest = push(h, status=FUTU_ORDER_STATUS_FILLED_ALL, fill_qty=3, fill_avg_price=-0.15, price=0.0)["order"]
    h.rust.get_order_list.side_effect = [[stale], [latest], [latest], [stale]]
    request = SimpleNamespace(instrument_id=None)
    reports = h.run(h.client.generate_order_status_reports(request))
    assert len(reports) == 1
    report = reports[0]
    assert report.instrument_id == order.instrument_id and report.order_status == OrderStatus.FILLED
    assert float(report.price) == 0.0 and float(report.avg_px) == -0.15
    request.open_only = True
    assert h.run(h.client.generate_order_status_reports(request)) == []


@pytest.mark.parametrize("op", ["modify", "cancel"])
def test_use_ack_id_before_the_first_push(h, op):
    order = order_for(h, load_spread(h))
    assert order.venue_order_id is None
    command = SimpleNamespace(
        client_order_id=order.client_order_id,
        venue_order_id=None,
        price=Price.from_str("1.10"),
        quantity=None,
        trigger_price=None,
    )
    if op == "modify":
        h.pending_update(order)
        h.run(h.client._modify_order(command))
        h.rust.modify_order.assert_called_once_with(0, ACC_ID, 2, EX_ID, 1, 3.0, 1.1, None)
        assert len(h.events_of(OrderUpdated)) == 1
    else:
        h.pending_cancel(order)
        h.run(h.client._cancel_order(command))
        h.rust.modify_order.assert_called_once_with(0, ACC_ID, 2, EX_ID, 2, None, None)
        h.client._handle_push_order(push(h, status=FUTU_ORDER_STATUS_CANCELLED_ALL))
        assert order.status == OrderStatus.CANCELED


def test_wrong_order_id_cannot_target_a_different_combo(h):
    order = order_for(h, load_spread(h))
    h.client._handle_push_order(push(h))
    command = SimpleNamespace(
        client_order_id=order.client_order_id,
        venue_order_id=VenueOrderId("OTHER"),
        price=Price.from_str("1.10"),
        quantity=None,
        trigger_price=None,
    )
    h.pending_update(order)
    h.run(h.client._modify_order(command))
    h.pending_cancel(order)
    h.run(h.client._cancel_order(command))
    assert len(h.events_of(OrderModifyRejected)) == len(h.events_of(OrderCancelRejected)) == 1
    assert order.status == OrderStatus.ACCEPTED and order.venue_order_id == VenueOrderId(EX_ID)
    h.rust.modify_order.assert_not_called()


def test_fill_during_modify_wins_over_late_ack(h):
    order = order_for(h, load_spread(h))
    h.client._handle_push_order(push(h))
    h.pending_update(order)

    async def fill():
        h.client._handle_push_order(push(h, status=FUTU_ORDER_STATUS_FILLED_ALL, fill_qty=3, fill_avg_price=1.20))

    h.rust.modify_order.side_effect = lambda *args: asyncio.run_coroutine_threadsafe(fill(), h.loop).result(timeout=3)
    h.run(
        h.client._modify_order(
            SimpleNamespace(
                client_order_id=order.client_order_id,
                venue_order_id=None,
                price=Price.from_str("1.10"),
                quantity=None,
                trigger_price=None,
            )
        )
    )
    assert order.status == OrderStatus.FILLED
    assert not h.events_of(OrderUpdated) and not h.events_of(OrderModifyRejected)


def test_spread_modify_and_cancel_preserve_opaque_venue_id(h):
    order = order_for(h, load_spread(h), OrderSide.SELL)
    h.client._handle_push_order(push(h, side=OrderSide.SELL))
    h.pending_update(order)
    command = SimpleNamespace(
        client_order_id=order.client_order_id,
        venue_order_id=order.venue_order_id,
        price=Price.from_str("1.10"),
        quantity=None,
        trigger_price=None,
    )
    h.run(h.client._modify_order(command))
    h.rust.modify_order.assert_called_once_with(0, ACC_ID, 2, EX_ID, 1, 3.0, -1.1, None)
    assert float(h.events_of(OrderUpdated)[0].price) == 1.1
    h.pending_cancel(order)
    h.run(h.client._cancel_order(command))
    h.rust.modify_order.assert_called_with(0, ACC_ID, 2, EX_ID, 2, None, None)
    h.client._handle_push_order(
        push(h, side=OrderSide.SELL, status=FUTU_ORDER_STATUS_CANCELLED_PART, fill_qty=1, fill_avg_price=-1.1)
    )
    assert [type(e) for e in h.events[-2:]] == [OrderFilled, OrderCanceled]


@pytest.fixture
def gateway(h):
    """Run the actual extension against a local OpenD protocol server."""
    client = pytest.importorskip("futu_opend_nt._rust").PyFutuClient()
    server = FakeOpenD().start()
    server.handlers[1001] = lambda _: init_connect_response(version=1009)
    try:
        client.connect("127.0.0.1", server.port, "combo-test", 100, request_timeout_secs=1)
        h.client._client = client
        yield client, server
    finally:
        h.client._client = h.rust
        client.disconnect()
        server.stop()


def load_butterfly_over_tcp(h, gateway):
    client, server = gateway
    account = f_varint(1, 0) + f_varint(2, ACC_ID) + f_varint(3, 2) + f_varint(4, 1) + f_varint(7, 2)
    server.handlers[2001] = lambda _: f_varint(1, 0) + f_bytes(4, f_bytes(1, account))
    h.client._trd_market = 2
    h.run(h.client._discover_account())
    assert h.client._sim_acc_type == 2

    expected = b""
    response = b""
    for idx, (code, _) in enumerate(BUTTERFLY, start=1):
        sec = f_varint(1, 11) + f_str(2, code)
        expected += f_bytes(3, sec)
        basic = (
            f_bytes(1, sec)
            + f_varint(2, idx)
            + f_varint(3, 100)
            + f_varint(4, 8)
            + f_str(5, "Call")
            + f_str(6, "2026-01-01")
        )
        option = (
            f_varint(1, 1)
            + f_bytes(2, f_varint(1, 11) + f_str(2, "AAPL"))
            + f_str(3, "2027-01-15")
            + f_double(4, static_info(code)["strike_price"])
            + f_varint(5, 0)
            + f_str(6, "US")
            + f_double(7, 1800043200.0)
        )
        response += f_bytes(1, f_bytes(1, basic) + f_bytes(3, option))
    queries = []
    server.handlers[3202] = lambda body: queries.append(body) or f_varint(1, 0) + f_bytes(4, response)
    provider = FutuInstrumentProvider(client)
    h.run(provider.load_async(spread_id()))
    assert queries == [f_bytes(1, expected)]
    for instrument in provider.list_all():
        h.cache.add_instrument(instrument)
    assert h.cache.instrument(spread_id()).multiplier == 100
    return h.cache.instrument(spread_id())


def test_combo_over_tcp_from_nautilus_to_push_history_and_cancel(h, gateway):
    client, server = gateway
    channel = client.start_push([2208])
    # Encode the broker messages independently from the Rust schema.
    header = f_varint(1, 0) + f_varint(2, ACC_ID) + f_varint(3, 2)
    legs = [
        f_bytes(1, f_varint(1, 11) + f_str(2, code)) + f_varint(2, 2 if ratio > 0 else 1) + f_double(3, abs(ratio))
        for code, ratio in BUTTERFLY
    ]
    requests = []

    def respond(body):
        requests.append(body)
        return f_varint(1, 0) + f_bytes(4, f_bytes(1, header) + f_str(2, EX_ID))

    server.handlers[2227] = respond
    order = order_for(h, load_butterfly_over_tcp(h, gateway), OrderSide.SELL)
    assert h.cache.venue_order_id(order.client_order_id) == VenueOrderId(EX_ID)
    assert [p for p, _ in server.received if p in (2202, 2227)] == [2227]
    assert requests[0].endswith(
        f_bytes(2, header)
        + b"".join(f_bytes(3, leg) for leg in legs)
        + f_double(4, 3.0)
        + f_double(5, -1.25)
        + f_varint(6, 1)
        + f_varint(7, 0)
        + f_str(9, "COMBO-1")
    )

    wire_order = (
        f_varint(1, 0)
        + f_varint(2, 1)
        + f_varint(3, 10)
        + f_varint(4, 0)
        + f_str(5, EX_ID)
        + f_str(6, "COMBO")
        + f_str(7, "Butterfly")
        + f_double(8, 3)
        + f_double(9, -1.25)
        + f_str(10, "2026-09-01 10:00:00")
        + f_str(11, "2026-09-01 10:00:01")
        + f_double(12, 2)
        + f_double(13, -1.3)
        + f_varint(15, 2)
        + f_str(18, "COMBO-1")
        + f_varint(19, 0)
        + f_varint(31, 9)
        + b"".join(f_bytes(32, leg) for leg in reversed(legs))
    )
    reply = f_varint(1, 0) + f_bytes(4, f_bytes(1, header) + f_bytes(2, wire_order))
    server.handlers[2201] = server.handlers[2221] = lambda _: reply
    for _ in range(2):
        server.push(2208, reply)
        data = client.poll_push(channel, 2000)["data"]
        assert data["trd_market"] == 2
        h.client._handle_push_order(data)
    assert data["order"]["strategy_type"] == 9
    assert data["order"]["combo_legs"][1]["qty_ratio"] == 2.0
    assert client.get_order_list(0, ACC_ID, 2) == client.get_history_order_list(0, ACC_ID, 2) == [data["order"]]
    assert order.status == OrderStatus.PARTIALLY_FILLED
    assert [(int(e.last_qty), float(e.last_px)) for e in h.events_of(OrderFilled)] == [(2, 1.3)]

    def change_reply(body):
        requests.append(body)
        ids = f_varint(2, 0) + f_str(3, EX_ID) if body.endswith(f_str(16, EX_ID)) else f_varint(2, 54321)
        return f_varint(1, 0) + f_bytes(4, f_bytes(1, header) + ids)

    server.handlers[2205] = change_reply
    h.pending_cancel(order)
    h.run(
        h.client._cancel_order(
            SimpleNamespace(
                client_order_id=order.client_order_id,
                venue_order_id=order.venue_order_id,
            )
        )
    )
    assert requests[-1].endswith(f_bytes(2, header) + f_varint(3, 0) + f_varint(4, 2) + f_str(16, EX_ID))
    client.modify_order(0, ACC_ID, 2, 54321, 2)
    assert requests[-1].endswith(f_bytes(2, header) + f_varint(3, 54321) + f_varint(4, 2))


@pytest.mark.parametrize(("version", "build", "supported"), [
    (904, 5418, False), (1007, 0, False), (1007, 6707, False), (1007, 6708, True), (1008, 0, True),
])
def test_option_combo_version_check_precedes_any_placement(h, version, build, supported):
    h.rust.server_version.return_value = version
    h.rust.get_server_build_no.return_value = build
    order = order_for(h, load_spread(h), OrderSide.BUY)
    assert h.rust.get_server_build_no.call_count == int(version == 1007)
    assert h.rust.place_combo_order.call_count == int(supported)
    assert (order.status == OrderStatus.SUBMITTED) == supported
    if not supported:
        assert order.status == OrderStatus.REJECTED
        h.rust.get_order_list.assert_not_called()
    h.rust.place_order.assert_not_called()


@pytest.mark.parametrize(("version", "build", "supported"), [
    (904, 5418, False), (1007, 6707, False), (1007, 6708, True), (1009, 6908, True),
])
def test_native_option_combo_requires_a_compatible_opend_version(gateway, version, build, supported):
    client, server = gateway
    client.disconnect()
    server.handlers[1001] = lambda _: init_connect_response(version=version)
    server.handlers[1002] = lambda _: global_state_response(version=version, build=build)
    server.handlers[2227] = lambda _: f_varint(1, -1) + f_str(2, "mock broker rejection")
    client.connect("127.0.0.1", server.port, "combo-test", 100, request_timeout_secs=1)
    legs = [(11, LOW, 1, 1), (11, MID, 2, 2)]
    with pytest.raises(RuntimeError if supported else ValueError, match="mock broker rejection" if supported else "10.7.6708"):
        client.place_combo_order(0, ACC_ID, 2, legs, 1, 0)
    assert sum(p == 1002 for p, _ in server.received) == int(version == 1007)
    assert sum(p == 2227 for p, _ in server.received) == int(supported)
    assert not any(p == 2202 for p, _ in server.received)


def test_combo_transport_refuses_live_and_never_retries_lost_response(gateway):
    client, server = gateway
    legs = [(11, LOW, 1, 1), (11, MID, 2, 2)]
    with pytest.raises(ValueError, match="simulation"):
        client.place_combo_order(1, ACC_ID, 2, legs, 1, 0)
    with pytest.raises(ValueError, match="quantity"):
        client.place_combo_order(0, ACC_ID, 2, legs, 0.5, 0)
    with pytest.raises(ValueError, match="simulation"):
        client.modify_order(1, ACC_ID, 2, EX_ID, 2)
    with pytest.raises(ValueError, match="invalid combo"):
        client.modify_order(0, ACC_ID, 2, EX_ID, 1, 0.5, 0)
    with pytest.raises(ValueError, match="extended order ID"):
        client.modify_order(0, ACC_ID, 2, "0", 2)
    assert not any(p in (2205, 2227) for p, _ in server.received)
    server.handlers[2227] = lambda _: f_varint(1, -1) + f_str(2, "rejected")
    with pytest.raises(RuntimeError, match="rejected"):
        client.place_combo_order(0, ACC_ID, 2, legs, 1, 0)
    server.ignore_protos.add(2227)
    with pytest.raises(ConnectionError, match="timed out"):
        client.place_combo_order(0, ACC_ID, 2, legs, 1, 0)
    assert [p for p, _ in server.received if p in (2202, 2227)] == [2227, 2227]


@pytest.mark.parametrize("kind", ["place", "combo", "modify", "cancel_combo"])
def test_mutation_replies_require_matching_headers_and_order_identity(gateway, kind):
    client, server = gateway
    legs = [(11, LOW, 1, 1), (11, MID, 2, 2)]
    proto = {"place": 2202, "combo": 2227, "modify": 2205, "cancel_combo": 2205}[kind]

    def send():
        if kind == "place":
            return client.place_order(0, ACC_ID, 2, 1, 1, "AAPL", 10.0, 150.0)
        if kind == "combo":
            return client.place_combo_order(0, ACC_ID, 2, legs, 1, 1)
        if kind == "modify":
            return client.modify_order(0, ACC_ID, 2, 345, 1, 12.0, 150.0)
        return client.modify_order(0, ACC_ID, 2, EX_ID, 2)

    def response(env=0, account=ACC_ID, market=2, numeric=345, extended=EX_ID):
        account_header = f_varint(1, env) + f_varint(2, account) + f_varint(3, market)
        ids = f_str(2, extended) if kind == "combo" else f_varint(2, numeric) + f_str(3, extended)
        return f_varint(1, 0) + f_bytes(4, f_bytes(1, account_header) + ids)

    invalid = [f_varint(1, 0), response(env=1), response(account=999), response(market=1)]
    if kind == "place":
        invalid += [response(numeric=0)]
    elif kind == "combo":
        invalid += [response(extended="0"), response(extended="bad id")]
    elif kind == "modify":
        invalid += [response(numeric=10)]
    else:
        invalid += [response(extended="OTHER"), response(numeric=0, extended="")]
    for payload in invalid:
        server.handlers[proto] = lambda _, body=payload: body
        with pytest.raises(ConnectionError, match="decode error"):
            send()
    server.handlers[proto] = lambda _: response()
    result = send()
    if kind == "place":
        assert result == {"order_id": 345, "order_id_ex": EX_ID}
    elif kind == "combo":
        assert result == {"order_id_ex": EX_ID}
    else:
        assert result is None
    assert sum(p == proto for p, _ in server.received) == len(invalid) + 1


@pytest.mark.parametrize("ret_type", [-100, -200, -400, -800, -1, -500, None])
def test_gateway_envelope_codes_control_unknown_outcomes_not_error_text(gateway, ret_type):
    from futu_opend_nt.connection import outcome_unknown

    client, server = gateway
    assert server.port != 11111
    unknown = ret_type not in (-1, -500)
    text = "结果待确认" if unknown else "rejected: invalid timeout parameter"
    payload = b"" if ret_type is None else f_varint(1, ret_type) + f_str(2, text)
    legs = [(11, LOW, 1, 1), (11, MID, 2, 2)]
    attempts = [
        (3001, lambda: client.subscribe([(1, "00700")], [1], True)),
        (2202, lambda: client.place_order(0, ACC_ID, 2, 1, 1, "AAPL", 10.0, 150.0)),
        (2227, lambda: client.place_combo_order(0, ACC_ID, 2, legs, 1, 1)),
        (2205, lambda: client.modify_order(0, ACC_ID, 2, 345, 1, 12.0, 150.0)),
        (2205, lambda: client.modify_order(0, ACC_ID, 2, EX_ID, 2)),
    ]
    for proto, send in attempts:
        server.handlers[proto] = lambda _: payload
        expected = ConnectionError if unknown and proto != 3001 else RuntimeError
        with pytest.raises(expected) as caught:
            send()
        assert outcome_unknown(caught.value) == unknown
        if expected is RuntimeError:
            assert caught.value.outcome_unknown == unknown
    assert [p for p, _ in server.received if p not in (1001, 1004)] == [proto for proto, _ in attempts]
