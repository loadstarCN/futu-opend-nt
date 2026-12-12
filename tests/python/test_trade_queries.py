"""Reconciliation at the real Nautilus and protobuf boundaries, without broker access."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import call

import pytest
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.identifiers import VenueOrderId

from futu_opend_nt import FutuOrderFeeItem, FutuOrderFeeReport, limits
from futu_opend_nt.constants import (
    FUTU_FILL_STATUS_CANCELLED,
    FUTU_FILL_STATUS_CHANGED,
    FUTU_ORDER_STATUS_FILLED_ALL,
)
from futu_opend_nt.trade_queries import TradeQueryLimit, trade_history_windows
from tests.python.fake_opend import FakeOpenD, f_bytes, f_double, f_str, f_varint
from tests.python.test_execution import ACC_ID, ACCOUNT_ID, HK_INSTRUMENT, Harness

START = datetime.fromtimestamp(1718400001, UTC)
END = START + timedelta(seconds=1)


@pytest.fixture
def h():
    harness = Harness()
    harness.client._trd_env = 1  # Mock real-account queries, never connect to a broker.
    try:
        yield harness
    finally:
        harness.loop.close()


def interval(**changes):
    return SimpleNamespace(
        **(dict(instrument_id=HK_INSTRUMENT.id, venue_order_id=None, start=START, end=END) | changes)
    )


def test_windows_cover_market_days_even_across_both_us_dst_changes():
    # The two instants are both 01:30 in New York.
    first = datetime(2025, 11, 2, 5, 30, tzinfo=UTC)
    second = first + timedelta(hours=1)
    assert list(trade_history_windows(2, first, second, second)) == [
        ("2025-11-02 00:00:00.000", "2025-11-02 23:59:59.999")
    ]
    midnight = datetime(2025, 1, 1, 5, tzinfo=UTC)
    assert list(trade_history_windows(2, midnight, None, datetime(2025, 4, 1, 4, tzinfo=UTC))) == [
        ("2025-01-01 00:00:00.000", "2025-03-31 23:59:59.999"),
        ("2025-04-01 00:00:00.000", "2025-04-01 23:59:59.999"),
    ]
    assert list(trade_history_windows(1, None, None, second)) == []
    assert list(trade_history_windows(4, None, second, second))[0][0] == "2025-08-04 00:00:00.000"


def test_empty_range_and_reversed_dates_do_not_query_history(h):
    with pytest.raises(ValueError, match="start is after end"):
        h.run(h.client.generate_order_status_reports(interval(start=END, end=START)))
    h.rust.get_order_list.assert_not_called()
    h.rust.get_order_list.return_value = [h.order_push()["order"]]
    assert len(h.run(h.client.generate_order_status_reports(interval(start=None, end=None)))) == 1
    assert len(h.run(h.client.generate_order_status_reports(interval(open_only=True)))) == 1
    h.rust.get_history_order_list.assert_not_called()
    h.client._trd_env = 0
    assert h.run(h.client.generate_fill_reports(interval())) == []
    h.rust.get_order_fill_list.assert_not_called()
    h.rust.get_history_order_fill_list.assert_not_called()


def test_order_history_preserves_the_latest_state_and_filters_exact_time_and_security(h):
    working = h.order_push()["order"]
    filled = dict(working, order_status=FUTU_ORDER_STATUS_FILLED_ALL, fill_qty=100, fill_avg_price=299.9)
    h.rust.get_order_list.return_value = [working]
    h.rust.get_history_order_list.return_value = [
        filled,
        h.order_push(556, code="09988")["order"],
        h.order_push(557, update_timestamp=START.timestamp() - 0.001)["order"],
        h.order_push(558, update_timestamp=END.timestamp() + 0.001)["order"],
        h.order_push(559, update_timestamp=END.timestamp())["order"],
    ]
    reports = h.run(h.client.generate_order_status_reports(interval()))
    assert [(r.venue_order_id.value, r.order_status) for r in reports] == [
        ("555", OrderStatus.FILLED),
        ("559", OrderStatus.ACCEPTED),
    ]
    h.rust.get_history_order_list.assert_called_once_with(
        1,
        ACC_ID,
        1,
        codes=["00700"],
        begin_time="2024-06-15 00:00:00.000",
        end_time="2024-06-15 23:59:59.999",
    )
    assert not h.events


def test_history_corrections_and_cancellations_supersede_stale_fills(h):
    first = h.fill_push(fill_id=91)["fill"]
    second = h.fill_push(fill_id=92)["fill"]
    h.rust.get_order_fill_list.return_value = [first, second]
    h.rust.get_history_order_fill_list.return_value = [
        dict(first, status=FUTU_FILL_STATUS_CANCELLED),
        dict(second, status=FUTU_FILL_STATUS_CHANGED, price=280, update_timestamp=END.timestamp() + 1),
        h.fill_push(order_id=333, fill_id=93)["fill"],
        dict(h.fill_push(fill_id=94)["fill"], create_timestamp=START.timestamp() - 0.001),
    ]
    reports = h.run(h.client.generate_fill_reports(interval(venue_order_id=VenueOrderId("555"))))
    assert [(r.trade_id.value, float(r.last_px)) for r in reports] == [("92", 280)]
    h.rust.get_history_order_fill_list.assert_called_once_with(
        1,
        ACC_ID,
        1,
        codes=["00700"],
        begin_time="2024-06-15 00:00:00.000",
        end_time="2024-06-15 23:59:59.999",
    )
    assert not h.events


def test_end_only_excludes_earlier_seconds_on_the_first_local_day(h):
    boundary = (END - timedelta(days=90)).timestamp()
    h.rust.get_order_fill_list.return_value = []
    h.rust.get_history_order_fill_list.return_value = [
        dict(h.fill_push(fill_id=10)["fill"], create_timestamp=boundary - 1),
        dict(h.fill_push(fill_id=11)["fill"], create_timestamp=boundary),
    ]
    reports = h.run(h.client.generate_fill_reports(interval(start=None)))
    assert [r.trade_id.value for r in reports] == ["11"]


def test_extended_only_fill_ids_and_duplicate_markets(h):
    h.client._trd_market_auth_list = [1, 1, 2]
    h.rust.get_order_fill_list.return_value = [dict(h.fill_push()["fill"], order_id=None, fill_id=0)]
    reports = h.run(h.client.generate_fill_reports(interval(instrument_id=None, start=None, end=None)))
    assert [(r.venue_order_id.value, r.trade_id.value) for r in reports] == [("EX555", "FEX9001")]
    assert h.rust.get_order_fill_list.call_args_list == [call(1, ACC_ID, 1), call(1, ACC_ID, 2)]
    h.rust.get_history_order_fill_list.assert_not_called()


def test_history_failure_or_account_change_must_not_return_partial_results(h):
    h.rust.get_history_order_list.side_effect = RuntimeError("offline")
    with pytest.raises(RuntimeError, match="query market 1"):
        h.run(h.client.generate_order_status_reports(interval()))
    h.rust.get_order_list.assert_not_called()

    def change_account(*args):
        h.client._acc_id += 1
        return [h.fill_push()["fill"]]

    h.rust.get_order_fill_list.side_effect = change_account
    with pytest.raises(RuntimeError, match="changed during query"):
        h.run(h.client.generate_fill_reports(interval(start=None, end=None)))


def test_throttle_scoped_by_endpoint_and_account(h, monkeypatch):
    now = 0.0
    waits = []

    async def sleep(seconds):
        nonlocal now
        waits.append(seconds)
        now += seconds

    monkeypatch.setattr(limits, "monotonic", lambda: now)
    monkeypatch.setattr(limits, "asyncio", SimpleNamespace(sleep=sleep))
    limiter = TradeQueryLimit()
    for _ in range(10):
        h.run(limiter.acquire(1, "orders"))
    h.run(limiter.acquire(2, "orders"))
    h.run(limiter.acquire(1, "fills"))
    assert not waits
    now = 1.5
    h.run(limiter.acquire(1, "orders"))
    assert waits == [28.5]


@pytest.fixture
def gateway():
    client = pytest.importorskip("futu_opend_nt._rust").PyFutuClient()
    server = FakeOpenD().start()
    try:
        client.connect("127.0.0.1", server.port, "trade-queries-test", 100, request_timeout_secs=2)
        yield client, server
    finally:
        client.disconnect()
        server.stop()


def header(env=1, account=ACC_ID, market=1):
    return f_varint(1, env) + f_varint(2, account) + f_varint(3, market)


def success(body=b""):
    return f_varint(1, 0) + f_bytes(4, f_bytes(1, header()) + body)


@pytest.mark.parametrize("proto,method,tag", [
    (2201, "get_order_list", 4), (2211, "get_order_fill_list", 3),
    (2102, "get_position_list", 5), (2101, "get_funds", 2),
])
def test_fresh_reads_set_only_the_correct_refresh_field_and_pin_the_connection(gateway, proto, method, tag):
    client, server = gateway
    sent = []
    server.handlers[proto] = lambda body: sent.append(body) or success()
    read = getattr(client, method)
    generation = client.connection_generation()
    read(1, ACC_ID, 1)
    read(1, ACC_ID, 1, refresh_cache=True, expected_generation=generation)
    with pytest.raises(ValueError, match="generation"):
        read(1, ACC_ID, 1, refresh_cache=True, expected_generation=generation + 1)
    payload = f_bytes(1, header())
    assert sent == [f_bytes(1, payload), f_bytes(1, payload + f_varint(tag, 1))]


def test_wire_history_conditions_and_compatible_fill_fields(gateway):
    client, server = gateway
    sent = []
    fill = (
        f_varint(1, 1)
        + f_varint(2, 9001)
        + f_str(3, "FEX9001")
        + f_varint(4, 555)
        + f_str(5, "EX555")
        + f_str(6, "00700")
        + f_str(7, "TENCENT")
        + f_double(8, 100.0)
        + f_double(9, 290.0)
        + f_str(10, "2024-06-15 02:40:02")
        + f_varint(11, 1001)
        + f_str(12, "Broker")
        + f_varint(13, 1)
        + f_double(14, END.timestamp())
        + f_varint(16, 0)
        + f_varint(17, 1)
    )
    server.handlers[2221] = lambda body: sent.append(body) or success()
    server.handlers[2222] = lambda body: sent.append(body) or success(f_bytes(2, fill))
    server.handlers[2211] = lambda _: success(f_bytes(2, fill))
    begin, finish = next(trade_history_windows(1, START, END, END))
    kwargs = dict(begin_time=begin, end_time=finish, codes=["00700"])
    assert client.get_history_order_list(1, ACC_ID, 1, [5], **kwargs) == []
    records = client.get_history_order_fill_list(1, ACC_ID, 1, **kwargs)
    assert records == client.get_order_fill_list(1, ACC_ID, 1)
    assert records[0]["counter_broker_id"] == 1001
    assert records[0]["update_timestamp"] is None
    assert records[0]["order_id_ex"] == "EX555"
    assert records[0]["trd_market"] == 1
    expected = f_bytes(1, header()) + f_bytes(2, f_str(1, "00700") + f_str(3, begin) + f_str(4, finish))
    assert sent == [f_bytes(1, expected + f_varint(3, 5)), f_bytes(1, expected)]
    with pytest.raises(ValueError, match="begin_time"):
        client.get_history_order_list(1, ACC_ID, 1, begin_time=begin)
    with pytest.raises(ValueError, match="begin_time"):
        client.get_history_order_fill_list(1, ACC_ID, 1, begin_time=finish, end_time=begin)
    assert len(sent) == 2


def test_empty_and_misdirected_wire_responses_are_not_empty_accounts(gateway):
    client, server = gateway
    for proto, method, extra in (
        (2101, client.get_funds, [2]),
        (2102, client.get_position_list, []),
        (2111, client.get_max_trd_qtys, [1, "00700", 300.0]),
        (2201, client.get_order_list, []),
        (2211, client.get_order_fill_list, []),
        (2221, client.get_history_order_list, []),
        (2222, client.get_history_order_fill_list, []),
        (2223, client.get_margin_ratio, [[(1, "00700")]]),
        (2225, client.get_order_fee, [["EX555"]]),
    ):
        server.handlers[proto] = lambda _: f_varint(1, 0)
        with pytest.raises(RuntimeError, match="missing trade response payload"):
            method(1, ACC_ID, 1, *extra)
        for bad_header in (header(env=0), header(account=99)):
            server.handlers[proto] = lambda _, h=bad_header: f_varint(1, 0) + f_bytes(4, f_bytes(1, h))
            with pytest.raises(RuntimeError, match="environment mismatch"):
                method(1, ACC_ID, 1, *extra)
        server.handlers[proto] = lambda _: f_varint(1, 0) + f_bytes(4, f_bytes(1, header(market=2)))
        with pytest.raises(RuntimeError, match="market mismatch"):
            method(1, ACC_ID, 1, *extra)


def fees(h, *numbers, **kwargs):
    ids = [VenueOrderId(str(n)) for n in numbers]
    return h.run(h.client.query_order_fees(HK_INSTRUMENT.id, ids, **kwargs))


def test_order_fees_resolve_server_ids_in_input_order_and_preserve_missing_data(h):
    h.rust.get_order_list.return_value = [
        h.order_push(1)["order"],
        h.order_push(2)["order"],
        h.order_push(3, order_id_ex="")["order"],
        h.order_push(4, code="09988")["order"],
        h.order_push(5)["order"],
        h.order_push(6)["order"],
    ]
    h.rust.get_order_fee.return_value = [
        dict(order_id_ex="EX1", fee_amount=0.0),
        dict(order_id_ex="EX6", fee_list=[dict(title="pending", value=None)]),
        dict(
            order_id_ex="EX2",
            fee_amount=1.225,
            fee_list=[
                dict(title="交易费", value=1.25),
                dict(title=None, value=-0.025),
            ],
        ),
    ]
    result = fees(h, 2, 1, 2, 3, 4, 5, 6, 7)
    assert [r.venue_order_id.value for r in result] == ["2", "1", "3", "4", "5", "6", "7"]
    assert result[0] == FutuOrderFeeReport(
        ACCOUNT_ID,
        HK_INSTRUMENT.id,
        VenueOrderId("2"),
        "EX2",
        True,
        Decimal("1.225"),
        (FutuOrderFeeItem("交易费", Decimal("1.25")), FutuOrderFeeItem(None, Decimal("-0.025"))),
    )
    assert result[1].available and result[1].fee_amount == Decimal("0")
    assert not result[2].available and result[2].order_id_ex is None
    assert not result[3].available and result[3].order_id_ex is None
    assert not result[4].available and result[4].order_id_ex == "EX5"
    assert result[5].available and result[5].fee_amount is None
    assert result[5].fee_items == (FutuOrderFeeItem("pending", None),)
    assert not result[6].available and result[6].order_id_ex is None
    h.rust.get_order_fee.assert_called_once_with(1, ACC_ID, 1, ["EX2", "EX1", "EX5", "EX6"])
    h.rust.get_history_order_list.assert_not_called()
    assert not h.events and not h.account_states


def test_fee_history_resolves_only_requested_orders_within_time_bounds(h):
    h.rust.get_order_list.return_value = [h.order_push(3, update_timestamp=END.timestamp() + 1)["order"]]
    h.rust.get_history_order_list.return_value = [h.order_push(n)["order"] for n in (1, 2, 3)]
    h.rust.get_order_fee.return_value = [dict(order_id_ex="EX1", fee_amount=2.3)]
    results = fees(h, 1, 3, start=START, end=END)
    assert len(results) == 2
    assert results[0].fee_amount == Decimal("2.3")
    assert not results[1].available
    h.rust.get_order_fee.assert_called_once_with(1, ACC_ID, 1, ["EX1"])
    assert h.rust.get_history_order_list.call_args.kwargs["codes"] == ["00700"]


def test_fee_query_rejects_simulation_and_invalid_ids_before_io(h):
    assert fees(h) == []
    with pytest.raises(ValueError, match="VenueOrderId"):
        fees(h, 0)
    h.client._trd_env = 0
    with pytest.raises(ValueError, match="live trading account"):
        fees(h, 123)
    h.rust.get_order_list.assert_not_called()
    h.rust.get_order_fee.assert_not_called()


def test_fee_batches_never_exceed_400_orders(h):
    h.rust.get_order_list.return_value = [h.order_push(n)["order"] for n in range(1, 402)]
    h.rust.get_order_fee.side_effect = lambda *args: [dict(order_id_ex=ex, fee_amount=1.0) for ex in args[-1]]
    results = fees(h, *range(1, 402))
    assert len(results) == 401 and all(r.available for r in results)
    assert [len(c.args[-1]) for c in h.rust.get_order_fee.call_args_list] == [400, 1]
    assert results[-1].order_id_ex == "EX401"


@pytest.mark.parametrize("other_id,other_ex", [(1, "UNRELATED"), (2, "EX1")])
def test_fee_ambiguous_id_mapping_rejected_before_sending(h, other_id, other_ex):
    h.rust.get_order_list.return_value = [
        h.order_push(1)["order"],
        h.order_push(other_id, order_id_ex=other_ex)["order"],
    ]
    with pytest.raises(ValueError, match="Conflicting OpenD fee order IDs"):
        fees(h, 1, 2)
    h.rust.get_order_fee.assert_not_called()


@pytest.mark.parametrize(
    "rows,reason",
    [
        ([dict(order_id_ex="EX99")], "Unexpected"),
        ([dict(order_id_ex="EX1", fee_amount=n) for n in (1, 2)], "Conflicting"),
        ([dict(order_id_ex="EX1", fee_amount=float("nan"))], "Non-finite"),
        ([dict(order_id_ex="EX1", fee_list=[dict(value=float("inf"))])], "Non-finite"),
    ],
)
def test_fee_response_cannot_be_assigned_to_wrong_order_or_silently_overwritten(h, rows, reason):
    h.rust.get_order_list.return_value = [h.order_push(1)["order"]]
    h.rust.get_order_fee.return_value = rows
    with pytest.raises(ValueError, match=reason):
        fees(h, 1)


def test_order_fee_protocol_preserves_optional_items(gateway):
    client, server = gateway
    sent = []
    fee = f_str(1, "EX555") + f_double(2, 0.125) + f_bytes(3, f_str(1, "交易费") + f_double(2, 0.125))
    unpriced = f_str(1, "EX556") + f_bytes(3, b"")
    server.handlers[2225] = lambda body: sent.append(body) or success(f_bytes(2, fee) + f_bytes(2, unpriced))
    assert client.get_order_fee(1, ACC_ID, 1, ["EX555", "EX556"]) == [
        dict(order_id_ex="EX555", fee_amount=0.125, fee_list=[dict(title="交易费", value=0.125)]),
        dict(order_id_ex="EX556", fee_amount=None, fee_list=[dict(title=None, value=None)]),
    ]
    assert sent == [f_bytes(1, f_bytes(1, header()) + f_str(2, "EX555") + f_str(2, "EX556"))]


@pytest.mark.parametrize("proto", [2208, 2218])
def test_failed_push_with_payload_is_never_applied(gateway, proto):
    client, server = gateway
    ch = client.start_push([proto])
    fake = f_bytes(4, f_bytes(1, header()) + f_bytes(2, b""))
    server.push(proto, f_varint(1, -1) + f_str(2, "private details") + fake)
    with pytest.raises(ValueError, match="retType=-1") as exc:
        client.poll_push(ch, 2000)
    assert "private" not in str(exc.value)
    server.push(proto, f_varint(1, 0) + fake)
    assert client.poll_push(ch, 2000)["data"]["trd_market"] == 1


@pytest.mark.parametrize("method", ["get_order_list", "get_order_fill_list", "get_position_list", "get_order_fee"])
def test_rejects_old_connection_results_even_when_the_account_is_unchanged(h, method):
    h.rust.connection_generation.return_value = 3
    h.rust.get_order_list.return_value = [h.order_push()["order"]]

    def reconnect(*args):
        h.rust.connection_generation.return_value = 4
        return []

    getattr(h.rust, method).side_effect = reconnect
    command = interval(start=None, end=None)
    with pytest.raises(RuntimeError, match="changed during query|query market 1"):
        if method == "get_order_list":
            h.run(h.client.generate_order_status_reports(command))
        elif method == "get_order_fill_list":
            h.run(h.client.generate_fill_reports(command))
        elif method == "get_position_list":
            h.run(h.client.generate_position_status_reports(command))
        else:
            fees(h, 555)
    assert not h.events and not h.account_states


def test_reconnect_during_history_read_stops_before_next_window(h):
    h.rust.connection_generation.return_value = 3

    def reconnect(*args, **kwargs):
        h.rust.connection_generation.return_value = 4
        return [h.fill_push()["fill"]]

    h.rust.get_history_order_fill_list.side_effect = reconnect
    with pytest.raises(RuntimeError, match="changed during query"):
        h.run(h.client.generate_fill_reports(interval(start=START - timedelta(days=100))))
    assert h.rust.get_history_order_fill_list.call_count == 1
    h.rust.get_order_fill_list.assert_not_called()


@pytest.mark.parametrize("change", ["account", "generation", "authorized_markets", "disconnect"])
def test_stale_funds_cannot_overwrite_a_current_balance(h, change):
    h.rust.connection_generation.return_value = 3
    h.rust.get_funds.return_value = dict(currency=1, cash=900.0)
    h.run(h.client._update_account_state(initial=True))

    def stale_snapshot(*args):
        if change == "account":
            h.client._acc_id += 1
        elif change == "generation":
            h.rust.connection_generation.return_value = 4
        elif change == "authorized_markets":
            h.client._trd_market_auth_list = [2]
        else:
            h.rust.is_connected.return_value = False
        return dict(currency=1, cash=5.0)

    h.rust.get_funds.side_effect = stale_snapshot
    h.run(h.client._update_account_state())
    assert [float(state.balances[0].total) for state in h.account_states] == [900.0]


def test_position_lookup_checks_the_session_after_requesting_missing_metadata(h):
    h.rust.connection_generation.return_value = 3
    h.rust.get_position_list.return_value = [dict(code="09988", sec_market=1, qty=1.58)]

    def stale_metadata(*args):
        h.rust.connection_generation.return_value = 4
        return [dict(market=1, code="09988", sec_type=3, lot_size=100)]

    h.rust.get_static_info.side_effect = stale_metadata
    with pytest.raises(RuntimeError, match="changed during query"):
        h.run(h.client.generate_position_status_reports(interval(instrument_id=None)))
    assert h.rust.get_position_list.call_count == 1
    assert all(i.id.symbol.value != "09988" for i in h.cache.instruments())


def test_reconcile_deal_id_within_its_order_as_for_live_pushes(h):
    first = h.fill_push(order_id=555, fill_id=9001)["fill"]
    second = h.fill_push(order_id=556, fill_id=9001, qty=10.5)["fill"]
    h.rust.get_order_fill_list.return_value = [first, second, first, second]
    h.rust.get_history_order_fill_list.return_value = [dict(first, status=FUTU_FILL_STATUS_CANCELLED)]
    rows = h.run(h.client.generate_fill_reports(interval()))
    assert [(r.venue_order_id.value, r.trade_id.value, float(r.last_qty)) for r in rows] == [("556", "9001", 10.5)]


def test_funds_without_market_access_do_not_send_a_request(h):
    h.client._trd_market_auth_list = [2]
    h.run(h.client._update_account_state())
    h.rust.get_funds.assert_not_called()
    assert not h.account_states


def test_stale_request_waiting_for_quota_is_not_sent(h):
    h.rust.connection_generation.return_value = 7

    async def replace_session(*args):
        h.rust.connection_generation.return_value = 8

    h.client._query_limit = SimpleNamespace(acquire=replace_session)
    with pytest.raises(RuntimeError, match="changed during query"):
        h.run(h.client.generate_fill_reports(interval()))
    h.rust.get_history_order_fill_list.assert_not_called()
    h.rust.get_order_fill_list.assert_not_called()


def test_same_position_from_two_authorized_markets_is_one_report(h):
    position = dict(code="00700", sec_market=1, qty=1.58, average_cost_price=300.2345)
    h.rust.get_position_list.side_effect = [[position], [dict(position, price=305)]]
    rows = h.run(h.client.generate_position_status_reports(interval(instrument_id=None)))
    assert [(r.instrument_id, float(r.quantity)) for r in rows] == [(HK_INSTRUMENT.id, 1.58)]


@pytest.mark.parametrize("changes", [{"qty": 2}, {"qty": -1.58}, {"average_cost_price": 301.1234}])
def test_contradictory_positions_do_not_silently_pick_one_snapshot(h, changes):
    position = dict(code="00700", sec_market=1, qty=1.58, average_cost_price=300.2345)
    h.rust.get_position_list.side_effect = [[position], [position | changes]]
    with pytest.raises(RuntimeError, match="Conflicting OpenD positions"):
        h.run(h.client.generate_position_status_reports(interval(instrument_id=None)))


@pytest.mark.parametrize("reverse", [False, True])
def test_repeated_position_prefers_known_opening_cost(h, reverse):
    position = dict(code="00700", sec_market=1, qty=1.58)
    records = [[position], [dict(position, average_cost_price=300.2345)]]
    h.rust.get_position_list.side_effect = records[::-1] if reverse else records
    rows = h.run(h.client.generate_position_status_reports(interval(instrument_id=None)))
    assert [r.avg_px_open for r in rows] == [Decimal("300.2345")]
