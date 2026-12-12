"""Nautilus request completion, including the full Cython DataEngine path."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from unittest.mock import call

import pandas as pd
import pytest
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.data import messages
from nautilus_trader.data.engine import DataEngine
from nautilus_trader.model.data import BarSpecification, BarType, OrderBookDeltas
from nautilus_trader.model.enums import AggregationSource, BarAggregation, PriceType
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.objects import QUANTITY_MAX

from futu_opend_nt import FutuDataRequestFailure
from futu_opend_nt.data import _bar_period_end_ns
from futu_opend_nt.parsing.market_data import (
    BarVolumeOutOfRange,
    bar_spec_to_futu_kl_type,
    bar_spec_to_futu_sub_type,
    futu_kl_type_to_bar_spec,
    futu_sub_type_to_kl_type,
    parse_futu_bar,
    parse_futu_quote_tick,
    parse_order_book_depth,
    parse_order_book_to_quote_tick,
    parse_push_order_book,
)
from tests.python.fake_opend import (
    FakeOpenD,
    basic_qot_push,
    f_bytes,
    f_double,
    f_str,
    f_varint,
    global_state_response,
    init_connect_response,
    ok_empty_response,
)
from tests.python.test_data_live import HK, IID, Harness, book_push, kl_push

START = pd.Timestamp("2024-06-14T01:30:00Z")
END = START + timedelta(minutes=1)


@pytest.fixture
def h():
    harness = Harness()
    try:
        yield harness
    finally:
        harness.loop.close()


def request_for(h, kind, callback=None, *, limit=1, step=1, iid=IID):
    args = dict(
        client_id=h.client.id,
        venue=iid.venue,
        callback=callback,
        request_id=UUID4(),
        ts_init=h.clock.timestamp_ns(),
        params={"subscription_name": "request-test"},
    )
    if kind == "book":
        return messages.RequestOrderBookSnapshot(instrument_id=iid, limit=limit, **args)
    args.update(start=START, end=END)
    if kind == "instruments":
        return messages.RequestInstruments(**args)
    if kind == "instrument":
        return messages.RequestInstrument(instrument_id=iid, **args)
    if kind == "bars":
        spec = BarSpecification(step, BarAggregation.MINUTE, PriceType.LAST)
        bar_type = BarType(iid, spec, AggregationSource.EXTERNAL)
        return messages.RequestBars(bar_type=bar_type, limit=limit, **args)
    cls = messages.RequestQuoteTicks if kind == "quotes" else messages.RequestTradeTicks
    return cls(instrument_id=iid, limit=limit, **args)


@pytest.mark.parametrize("kind", ["instrument", "instruments", "quotes", "trades", "bars", "book"])
def test_broker_failure_completes_real_message_bus_request_exactly_once(h, kind):
    engine = DataEngine(msgbus=h.msgbus, cache=h.cache, clock=h.clock)
    engine.register_client(h.client)
    notices = []
    h.msgbus.subscribe(topic=FutuDataRequestFailure.TOPIC, handler=notices.append)
    for method in ("get_static_info", "get_security_snapshot", "get_ticker", "get_history_kl", "get_order_book"):
        getattr(h.rust, method).side_effect = RuntimeError("offline")
    h.rust.stock_filter.side_effect = RuntimeError("offline")
    try:
        response = h.run(send_request(h, kind, expected_count=0))
        assert engine.response_count == 1
        (notice,) = notices
        assert notice.reason == "query_failed" and notice.client_id == h.client.id
        assert notice.correlation_id == response.correlation_id
        assert notice.instrument_id == (None if kind == "instruments" else IID)
        assert notice.venue == IID.venue
        assert notice.ts_init > 0 and "offline" not in repr(notice)
    finally:
        engine.dispose()


async def send_request(h, kind, expected_count):
    event = asyncio.Event()
    results = []

    def callback(response):
        results.append(response)
        event.set()

    request = request_for(h, kind, callback)
    h.msgbus.request(endpoint="DataEngine.request", request=request)
    await asyncio.wait_for(event.wait(), timeout=3)
    assert not h.msgbus.is_pending_request(request.id)
    (response,) = results
    assert response.correlation_id == request.id
    assert len(response.data) == expected_count
    assert response.params["subscription_name"] == "request-test"
    return response


def test_real_engine_receives_a_list_containing_one_timestamped_book(h):
    engine = DataEngine(msgbus=h.msgbus, cache=h.cache, clock=h.clock)
    engine.register_client(h.client)
    h.rust.get_order_book.return_value = book_push(levels=4)
    try:
        response = h.run(send_request(h, "book", expected_count=1))
        (book,) = response.data
        assert isinstance(book, OrderBookDeltas)
        assert book.instrument_id == IID
        assert book.ts_event == 1718400000_000_000_000
        assert len(book.deltas) == 3
        h.rust.get_order_book.assert_called_once_with(1, "00700", 1)
    finally:
        engine.dispose()


def collect(h, method, request):
    responses = []
    h.msgbus.register(endpoint="DataEngine.response", handler=responses.append)
    try:
        h.run(getattr(h.client, "_request_" + method)(request))
    finally:
        h.msgbus.deregister(endpoint="DataEngine.response", handler=responses.append)
    (result,) = responses
    assert result.correlation_id == request.id
    assert result.start == request.start and result.end == request.end
    assert "futu_error" not in request.params
    return result


def test_empty_and_failed_instrument_requests_end_with_distinct_results(h):
    h.rust.get_static_info.return_value = []
    empty = collect(h, "instrument", request_for(h, "instrument"))
    assert empty.data == [] and "futu_error" not in empty.params
    assert empty.data_type.metadata["instrument_id"] == IID
    h.rust.get_static_info.side_effect = RuntimeError("offline")
    failure = collect(h, "instrument", request_for(h, "instrument"))
    assert failure.data == [] and failure.params["futu_error"] == "query_failed"


def test_wrong_security_does_not_masquerade_as_a_valid_snapshot(h):
    h.rust.get_security_snapshot.return_value = [
        dict(market=1, code="09988", bid_price=200, ask_price=201, update_timestamp=START.timestamp())
    ]
    response = collect(h, "quote_ticks", request_for(h, "quotes"))
    assert response.data == [] and response.params["futu_error"] == "query_failed"
    h.rust.get_order_book.return_value = dict(book_push(), market=11)
    response = collect(h, "order_book_snapshot", request_for(h, "book"))
    assert response.data == [] and response.params["futu_error"] == "query_failed"


def test_latest_snapshot_cannot_answer_a_past_interval(h):
    h.rust.get_security_snapshot.return_value = [
        dict(market=1, code="00700", bid_price=200, ask_price=201, update_timestamp=END.timestamp() + 1)
    ]
    response = collect(h, "quote_ticks", request_for(h, "quotes"))
    assert response.data == [] and "futu_error" not in response.params


def test_tickers_respect_both_time_bounds_and_gateway_limit(h):
    h.rust.get_ticker.return_value = [
        dict(price=100, volume=2, sequence=i, timestamp=t)
        for i, t in enumerate([START.timestamp() - 1, START.timestamp(), END.timestamp(), END.timestamp() + 1], 1)
    ]
    response = collect(h, "trade_ticks", request_for(h, "trades", limit=5000))
    h.rust.get_ticker.assert_called_once_with(1, "00700", 1000)
    assert [tick.trade_id.value for tick in response.data] == ["2", "3"]


def test_unsupported_intervals_return_once_without_wire_queries(h):
    response = collect(h, "bars", request_for(h, "bars", step=4))
    assert response.data == [] and response.params["futu_error"] == "unsupported"
    response = collect(h, "order_book_deltas", request_for(h, "book"))
    assert response.data == [] and response.params["futu_error"] == "unsupported"
    assert not h.rust.method_calls


def test_history_boundaries_preserve_only_the_last_revision(h):
    h.rust.get_history_kl.return_value = [
        dict(timestamp=t, high_price=200, open_price=100, low_price=90, close_price=close, volume=100)
        for t, close in (
            (START.timestamp() - 1, 96),
            (END.timestamp(), 101),
            (START.timestamp(), 97),
            (END.timestamp(), 103),
            (END.timestamp() + 1, 104),
        )
    ]
    result = collect(h, "bars", request_for(h, "bars", limit=0))
    assert [float(bar.close) for bar in result.data] == [97, 103]


@pytest.fixture
def gateway():
    client = pytest.importorskip("futu_opend_nt._rust").PyFutuClient()
    server = FakeOpenD().start()
    try:
        client.connect("127.0.0.1", server.port, "data-test", 100, request_timeout_secs=2)
        yield client, server
    finally:
        client.disconnect()
        server.stop()


def response(payload, code="00700"):
    security = f_varint(1, 1) + f_str(2, code)
    return f_varint(1, 0) + f_bytes(4, f_bytes(1, security) + payload)


def kl(timestamp):
    return f_bytes(2, f_str(1, "2024-06-14 09:30:00") + f_varint(2, 0) + f_double(13, timestamp))


HISTORY = (1, "00700", 1, 1, "2024-06-13", "2024-06-14")


def test_history_continues_past_empty_page_with_opaque_key(gateway):
    client, server = gateway
    sent = []
    cursor = bytes([255, 0, 10, 128])
    replies = iter(
        [
            response(kl(1.0) + f_bytes(3, cursor)),
            response(f_bytes(3, b"next")),
            response(kl(2.0) + kl(3.0)),
        ]
    )
    server.handlers[3103] = lambda body: sent.append(body) or next(replies)
    assert [bar["timestamp"] for bar in client.get_history_kl(*HISTORY)] == [1.0, 2.0, 3.0]
    assert len(sent) == 3
    assert sent[1].endswith(f_bytes(8, cursor))
    assert sent[2].endswith(f_bytes(8, b"next"))


def test_history_honors_limit_and_stops_on_cyclic_cursors(gateway):
    client, server = gateway
    sent = []
    server.handlers[3103] = lambda body: sent.append(body) or response(kl(1.0) + f_bytes(3, b"repeat"))
    assert len(client.get_history_kl(*HISTORY, 1)) == 1
    assert len(sent) == 1 and sent[0].endswith(f_varint(6, 1))
    with pytest.raises(RuntimeError, match="repeated OpenD history cursor"):
        client.get_history_kl(*HISTORY)
    assert len(sent) == 3


def test_history_limit_is_not_a_silent_truncation(gateway):
    client, server = gateway
    keys = iter(range(1, 52))
    server.handlers[3103] = lambda _: response(kl(1.0) + f_bytes(3, bytes([next(keys)])))
    with pytest.raises(RuntimeError, match="page limit reached"):
        client.get_history_kl(*HISTORY)
    assert len([p for p, _ in server.received if p == 3103]) == 50


def test_missing_or_unrelated_single_security_responses_must_not_be_relabelled(gateway):
    client, server = gateway
    for proto, method, args in (
        (3006, client.get_kl, HISTORY[:4]),
        (3010, client.get_ticker, HISTORY[:2]),
        (3012, client.get_order_book, HISTORY[:2]),
        (3103, client.get_history_kl, HISTORY),
    ):
        server.handlers[proto] = lambda _: response(b"", "09988")
        with pytest.raises(RuntimeError, match="security mismatch"):
            method(*args)
        server.handlers[proto] = lambda _: f_varint(1, 0)
        with pytest.raises(RuntimeError, match="missing quote response payload"):
            method(*args)


def test_order_book_query_and_push_agree_over_tcp(gateway):
    client, server = gateway
    level = f_double(1, 301.0) + f_varint(2, 300) + f_varint(3, 2)
    raw = response(f_bytes(3, level) + f_double(5, 1718400000.5) + f_double(7, 1718400001.0))
    server.handlers[3012] = lambda _: raw
    channel = client.start_push([3013])
    book = client.get_order_book(1, "00700", 10)
    server.push(3013, raw)
    assert client.poll_push(channel, 2000)["data"] == book
    assert book["svr_recv_time_bid_timestamp"] == 1718400000.5
    assert book["svr_recv_time_ask_timestamp"] == 1718400001.0
    assert book["bids"][0]["order_count"] == 2
    assert book["code"] == "00700" and book["market"] == 1


# Numeric values are from OpenD Qot_Common.proto, independent of the adapter's mappings.
@pytest.mark.parametrize(
    "period,kl_type,sub_type",
    [
        ("1-MINUTE", 1, 11),
        ("3-MINUTE", 10, 17),
        ("5-MINUTE", 6, 7),
        ("10-MINUTE", 12, 18),
        ("15-MINUTE", 7, 8),
        ("30-MINUTE", 8, 9),
        ("1-HOUR", 9, 10),
        ("2-HOUR", 13, 19),
        ("3-HOUR", 14, 20),
        ("4-HOUR", 15, 21),
        ("1-DAY", 2, 6),
        ("1-WEEK", 3, 12),
        ("1-MONTH", 4, 13),
        ("3-MONTH", 11, 15),
        ("1-YEAR", 5, 16),
    ],
)
def test_native_bar_period_round_trip_and_stream_lifecycle(h, period, kl_type, sub_type):
    bt = BarType.from_str(f"{IID}-{period}-LAST-EXTERNAL")
    assert bar_spec_to_futu_sub_type(bt.spec) == sub_type
    assert bar_spec_to_futu_kl_type(bt.spec) == kl_type
    assert futu_kl_type_to_bar_spec(kl_type) == bt.spec
    assert futu_sub_type_to_kl_type(sub_type) == kl_type
    h.run(h.client._subscribe_bars(bt))
    assert (1, "00700", sub_type) in h.client._active_streams
    h.client._handle_push_kl(kl_push(START.timestamp(), 345.1, kl_type=kl_type))
    next_bar = _bar_period_end_ns(bt, START.value)
    h.client._handle_push_kl(kl_push(next_bar / 1_000_000_000, 345.2, kl_type=kl_type))
    assert len(h.data) == 1 and h.data[0].bar_type == bt
    h.run(h.client._unsubscribe_bars(bt))
    assert bt not in h.client._partial_bars
    assert h.rust.subscribe.call_args_list == [
        call([(1, "00700")], [sub_type], True),
        call([(1, "00700")], [sub_type], False),
    ]
    h.rust.get_history_kl.return_value = []
    req = messages.RequestBars(bt, START, END, 10, h.client.id, IID.venue, None, UUID4(), h.clock.timestamp_ns(), {})
    response = collect(h, "bars", req)
    assert "futu_error" not in response.params
    assert h.rust.get_history_kl.call_args.args[3] == kl_type


@pytest.mark.parametrize(
    "period,opening,expected",
    [
        ("1-MONTH", "2024-02-01", "2024-03-01"),
        ("1-MONTH", "2025-02-01", "2025-03-01"),
        ("3-MONTH", "2024-12-30", "2025-01-01"),
        ("3-MONTH", "2024-04-01", "2024-07-01"),
        ("1-YEAR", "2024-01-02", "2025-01-01"),
        ("1-DAY", "2024-03-10", "2024-03-11"),
        ("1-DAY", "2024-11-03", "2024-11-04"),
        ("1-WEEK", "2024-03-04", "2024-03-11"),
    ],
)
def test_calendar_periods_close_on_the_next_local_boundary(period, opening, expected):
    iid = InstrumentId.from_str("AAPL.NASDAQ")
    bt = BarType.from_str(f"{iid}-{period}-LAST-EXTERNAL")
    zone = "America/New_York"
    assert _bar_period_end_ns(bt, pd.Timestamp(opening, tz=zone).value) == pd.Timestamp(expected, tz=zone).value


def test_first_replayed_bar_cannot_overwrite_a_later_incomplete_bar(h):
    bt = BarType.from_str(f"{IID}-1-MINUTE-LAST-EXTERNAL")
    h.run(h.client._subscribe_bars(bt))
    for timestamp, close in [(120, 345.2), (60, 345.1), (180, 345.3)]:
        h.client._handle_push_kl(kl_push(START.timestamp() + timestamp, close))
    assert [float(bar.close) for bar in h.data] == [345.2]


@pytest.mark.parametrize("price_type", [PriceType.BID, PriceType.ASK, PriceType.MID])
def test_trade_bars_must_not_be_mapped_to_another_price_type(price_type):
    spec = BarSpecification(5, BarAggregation.MINUTE, price_type)
    assert bar_spec_to_futu_kl_type(spec) is None
    assert bar_spec_to_futu_sub_type(spec) is None


def test_fractional_levels_match_for_tcp_query_push_and_all_consumers(h, gateway):
    client, server = gateway

    def level(price, precise_qty, count):
        return f_double(1, price) + f_varint(2, int(precise_qty)) + f_varint(3, count) + f_double(5, precise_qty)

    asks = [level(345.2001 + i / 10, i + 0.25, i + 1) for i in range(10)]
    bids = [level(345.1999 - i / 10, i + 0.125625, 2 * i + 1) for i in range(10)]
    body = response(b"".join(f_bytes(2, a) + f_bytes(3, b) for a, b in zip(asks, bids, strict=True)))
    server.handlers[3012] = lambda _: body
    ch = client.start_push([3013])
    raw = client.get_order_book(1, "00700", 10)
    server.push(3013, body)
    pushed = client.poll_push(ch, 2000)["data"]
    assert pushed == raw
    assert raw["bids"][0]["volume"] == 0 and raw["bids"][0]["hp_volume"] == 0.125625
    c = h.client
    c._subscribed_quote_ticks.add(IID)
    c._depth_snapshots[IID] = c._subscribed_order_books[IID] = 10
    c._handle_push_order_book(pushed)
    tick, updates, snapshot = h.data
    assert str(tick.bid_price) == "345.1999" and str(tick.ask_price) == "345.2001"
    assert str(tick.bid_size) == "0.125625" and str(tick.ask_size) == "0.250000"
    assert len(updates.deltas) == 21
    for i in range(10):
        bid, ask = snapshot.bids[i], snapshot.asks[i]
        assert str(bid.size) == f"{i}.125625" and str(ask.size) == f"{i}.25"
        assert snapshot.bid_counts[i] == 2 * i + 1 and snapshot.ask_counts[i] == i + 1
        assert updates.deltas[1 + i].order == bid
        assert updates.deltas[11 + i].order == ask


@pytest.mark.parametrize("hp", [0.0, -1.0, float("nan"), float("inf")])
def test_empty_or_invalid_hp_level_never_uses_stale_integer_volume(hp):
    data = book_push()
    data["bids"][0]["hp_volume"] = hp
    assert parse_order_book_to_quote_tick(data, IID, 1, HK) is None
    updates = parse_push_order_book(data, IID, 1, HK)
    depth = parse_order_book_depth(data, IID, 1, HK)
    assert len(updates.deltas) == 2
    assert int(depth.bids[0].size) == 0 and depth.bid_counts[0] == 0
    assert depth.asks[0] == updates.deltas[1].order


def test_hp_snapshot_and_basic_quote_fallback_over_tcp(gateway):
    client, server = gateway
    security = f_varint(1, 1) + f_str(2, "00700")
    basic = (
        f_bytes(1, security)
        + f_str(7, "2024-06-14 09:30:00.123")
        + f_double(18, 345.2001)
        + f_double(19, 345.2)
        + f_varint(20, 9)
        + f_varint(21, 8)
        + f_double(43, 2222.125625)
        + f_double(44, 0.25)
        + f_double(45, 0.0)
    )
    server.handlers[3203] = lambda _: f_varint(1, 0) + f_bytes(4, f_bytes(1, f_bytes(1, basic)))
    (row,) = client.get_security_snapshot([(1, "00700")])
    assert (row["hp_volume"], row["ask_vol"], row["bid_vol"]) == (2222.125625, 9, 8)
    tick = parse_futu_quote_tick(row, IID, 1, HK)
    assert str(tick.ask_price) == "345.2001" and str(tick.bid_price) == "345.2000"
    assert str(tick.bid_size) == "0.00" and str(tick.ask_size) == "0.25"
    assert tick.ts_event == START.value + 123_000_000
    payload = basic_qot_push(extra=f_double(26, 1200.333333))
    server.handlers[3004] = lambda _: payload
    ch = client.start_push([3005])
    (original,) = client.get_basic_qot([(1, "00700")])
    server.push(3005, payload)
    assert client.poll_push(ch, 2000)["data"] == [original]
    basic_tick = parse_futu_quote_tick(original, IID, 1, HK)
    assert str(basic_tick.bid_size) == "1200.333333"
    assert basic_tick.bid_size == basic_tick.ask_size


@pytest.mark.parametrize(
    ("kind", "method", "rpc"),
    [
        ("quotes", "quote_ticks", "get_security_snapshot"),
        ("trades", "trade_ticks", "get_ticker"),
        ("bars", "bars", "get_history_kl"),
        ("book", "order_book_snapshot", "get_order_book"),
        ("instrument", "instrument", "get_static_info"),
        ("instruments", "instruments", "stock_filter"),
    ],
)
@pytest.mark.parametrize("change", ["offline", "generation", "consumer"])
def test_request_completion_after_data_session_ends(h, kind, method, rpc, change):
    h.rust.is_connected.return_value = True
    h.rust.connection_generation.return_value = 1

    def end_session(*args, **kwargs):
        if change == "generation":
            h.rust.connection_generation.return_value = 2
        elif change == "consumer":
            # The execution client can keep the same socket and generation alive.
            h.client._quote_owner = object()
        else:
            h.rust.is_connected.return_value = False
        if kind == "book":
            return book_push()
        if kind == "instruments":
            return {"last_page": True, "all_count": 0, "data": []}
        if kind == "instrument":
            return [dict(market=1, code="00700", lot_size=100)]
        return []

    getattr(h.rust, rpc).side_effect = end_session
    result = collect(h, method, request_for(h, kind))
    getattr(h.rust, rpc).assert_called_once()
    assert not result.data and result.params["futu_error"] == "query_failed"
    assert not h.client._instrument_provider.list_all()


@pytest.mark.parametrize(
    ("kind", "method", "rpc"),
    [
        ("quotes", "quote_ticks", "get_security_snapshot"),
        ("trades", "trade_ticks", "get_ticker"),
        ("bars", "bars", "get_history_kl"),
        ("book", "order_book_snapshot", "get_order_book"),
    ],
)
def test_stopped_data_client_cannot_read_a_peers_connection(h, kind, method, rpc):
    h.client._quote_owner = None
    result = collect(h, method, request_for(h, kind))
    assert not result.data and result.params["futu_error"] == "query_failed"
    getattr(h.rust, rpc).assert_not_called()


def test_quote_queries_reject_success_without_a_payload(gateway):
    client, server = gateway
    for proto, method, args in (
        (3003, client.get_sub_info, ()),
        (3004, client.get_basic_qot, ([(1, "00700")],)),
        (3203, client.get_security_snapshot, ([(1, "00700")],)),
        (3205, client.get_plate_security, (1, "BK1001")),
        (3209, client.get_option_chain, (11, "AAPL", "2026-01-01", "2026-01-10")),
        (3224, client.get_option_expiration_date, (11, "AAPL")),
    ):
        server.handlers[proto] = lambda _: f_varint(1, 0)
        with pytest.raises(RuntimeError, match="missing .* payload"):
            method(*args)


@pytest.mark.parametrize("symbol", ["AAPL.UNKNOWN", "(1)AAPL270115C195000___((1))AAPL270115C200000.NASDAQ"])
@pytest.mark.parametrize(
    ("kind", "method"),
    [("quotes", "quote_ticks"), ("trades", "trade_ticks"), ("bars", "bars"), ("book", "order_book_snapshot")],
)
def test_unsupported_market_requests_complete_without_contacting_gateway(h, kind, method, symbol):
    result = collect(h, method, request_for(h, kind, iid=InstrumentId.from_str(symbol)))
    assert result.data == [] and result.params["futu_error"] == "unsupported"
    assert not h.rust.method_calls


def test_server_version_follows_handshake_without_an_extra_request():
    raw = pytest.importorskip("futu_opend_nt._rust").PyFutuClient()
    server = FakeOpenD().start()
    try:
        for version in (904, 1005, 0):
            assert raw.server_version() is None
            server.handlers[1001] = lambda _, v=version: init_connect_response(version=v)
            raw.connect("127.0.0.1", server.port, "version-test", 100, request_timeout_secs=2)
            assert raw.server_version() == (version or None)
            raw.disconnect()
        assert [proto for proto, _ in server.received if proto != 1004] == [1001] * 3
    finally:
        raw.disconnect()
        server.stop()


def test_quote_build_probe_is_shared_by_subscriptions_and_history_until_reconnect(h):
    raw = pytest.importorskip("futu_opend_nt._rust").PyFutuClient()
    h.client._client = h.client._conn.client = raw
    server = FakeOpenD().start()
    server.handlers[1001] = lambda _: init_connect_response(version=1005)
    server.handlers[3001] = lambda _: ok_empty_response()
    server.handlers[3103] = lambda _: response(b"")
    try:
        for build in (6507, 6508):
            server.handlers[1002] = lambda _, n=build: global_state_response(version=1005, build=n)
            raw.connect("127.0.0.1", server.port, "build-test", 100, request_timeout_secs=2)
            req = request_for(h, "bars", step=10)
            h.run(h.client._subscribe_bars(req.bar_type))
            result = collect(h, "bars", req)
            if build == 6507:
                assert result.params["futu_error"] == "unsupported"
                assert not h.client._active_streams
            else:
                assert "futu_error" not in result.params
                assert len(h.client._active_streams) == 1
            raw.disconnect()
        assert [proto for proto, _ in server.received if proto != 1004] == [1001, 1002, 1001, 1002, 3001, 3103]
    finally:
        raw.disconnect()
        server.stop()


@pytest.mark.parametrize("period", ["10-MINUTE", "2-HOUR", "3-HOUR", "4-HOUR"])
def test_native_periods_require_compatible_gateway_before_subscribing_or_querying(h, period):
    bt = BarType.from_str(f"{IID}-{period}-LAST-EXTERNAL")
    req = messages.RequestBars(bt, START, END, 10, h.client.id, IID.venue, None, UUID4(), h.clock.timestamp_ns(), {})
    h.rust.server_version.return_value = 904
    h.run(h.client._subscribe_bars(bt))
    assert not h.client._subscribed_bars and not h.client._active_streams
    result = collect(h, "bars", req)
    assert result.data == [] and result.params["futu_error"] == "unsupported"
    h.rust.get_history_kl.assert_not_called()
    h.rust.subscribe.assert_not_called()
    h.rust.server_version.return_value = 1005
    h.rust.get_server_build_no.return_value = 6508
    h.rust.get_history_kl.return_value = []
    h.run(h.client._subscribe_bars(bt))
    assert "futu_error" not in collect(h, "bars", req).params
    assert len(h.client._active_streams) == 1
    h.rust.get_history_kl.assert_called_once()
    h.rust.subscribe.assert_called_once()


@pytest.mark.parametrize(
    ("build", "reason"),
    [(6507, "unsupported"), (0, "query_failed"), (None, "query_failed"), (TimeoutError(), "query_failed")],
)
def test_extended_period_checks_the_build_before_subscribing_or_using_history_quota(h, build, reason):
    h.rust.connection_generation.return_value = 7
    h.rust.server_version.return_value = 1005
    h.rust.get_server_build_no.side_effect = [build, build]
    req = request_for(h, "bars", step=10)
    h.run(h.client._subscribe_bars(req.bar_type))
    assert not h.client._subscribed_bars and not h.client._active_streams
    assert collect(h, "bars", req).params["futu_error"] == reason
    assert h.rust.get_server_build_no.call_args_list == [call(expected_generation=7)] * 2
    h.rust.get_history_kl.assert_not_called()
    h.rust.subscribe.assert_not_called()


def test_reconnect_during_build_lookup_rejects_the_old_result(h):
    h.rust.connection_generation.return_value = 1
    h.rust.server_version.return_value = 1005

    def reconnect(*, expected_generation):
        assert expected_generation == 1
        h.rust.connection_generation.return_value = 2
        return 6508

    h.rust.get_server_build_no.side_effect = reconnect
    assert collect(h, "bars", request_for(h, "bars", step=10)).params["futu_error"] == "query_failed"
    assert h.rust.connection_generation.return_value == 2
    h.rust.get_history_kl.assert_not_called()


def test_build_lookup_timeout_can_recover_on_the_same_generation(h):
    bt = BarType.from_str(f"{IID}-2-HOUR-LAST-EXTERNAL")
    h.rust.connection_generation.return_value = 1
    h.rust.server_version.return_value = 1006
    h.run(h.client._subscribe_bars(bt))
    h.rust.get_server_build_no.assert_not_called()
    h.rust.connection_generation.return_value = 2
    h.rust.server_version.return_value = 1005
    h.rust.get_server_build_no.side_effect = [TimeoutError(), 6508]
    h.rust.subscribe.reset_mock()
    h.run(h.client._restore_subscriptions())
    assert not h.client._incompatible_streams and not h.client._active_streams
    assert h.client._restored_generation != 2
    h.rust.subscribe.assert_not_called()
    h.run(h.client._restore_subscriptions())
    assert h.client._restored_generation == 2 and h.client._active_streams == {(1, "00700", 19)}
    h.rust.subscribe.assert_called_once()


@pytest.mark.parametrize("version", [904, 1005])
def test_downgrade_keeps_demand_but_never_retries_an_incompatible_period_until_reconnect(h, version):
    bt = BarType.from_str(f"{IID}-2-HOUR-LAST-EXTERNAL")
    h.rust.server_version.return_value = 1005
    h.rust.get_server_build_no.return_value = 6508
    h.rust.connection_generation.return_value = 1
    h.run(h.client._subscribe_bars(bt))
    h.run(h.client._subscribe_trade_ticks(IID))
    h.rust.connection_generation.return_value = 2
    h.rust.server_version.return_value = version
    h.rust.get_server_build_no.return_value = 6507
    h.rust.subscribe.reset_mock()
    h.run(h.client._restore_subscriptions())
    assert h.client._restored_generation == 2
    assert h.client._active_streams == {(1, "00700", 4)}
    assert h.client._incompatible_streams == {(1, "00700", 19)}
    h.rust.subscribe.assert_called_once_with([(1, "00700")], [4], True)
    h.rust.connection_generation.return_value = 3
    h.rust.server_version.return_value = 1006
    h.run(h.client._restore_subscriptions())
    assert h.client._restored_generation == 3 and not h.client._incompatible_streams
    assert h.client._active_streams == {(1, "00700", 4), (1, "00700", 19)}


def test_oversized_bar_never_clips_or_silently_truncates_history(h):
    req = request_for(h, "bars", limit=0)
    row = dict(timestamp=START.timestamp(), high_price=110, open_price=95, low_price=90, close_price=100, volume=1)
    huge = dict(row, timestamp=END.timestamp(), volume=int(QUANTITY_MAX) + 1)
    with pytest.raises(BarVolumeOutOfRange, match=f"QUANTITY_MAX={int(QUANTITY_MAX)}"):
        parse_futu_bar(huge, req.bar_type)
    h.rust.get_history_kl.return_value = [row, huge]
    response = collect(h, "bars", req)
    assert response.data == [] and response.params["futu_error"] == "volume_out_of_range"
    assert huge["volume"] == int(QUANTITY_MAX) + 1
    # An explicit fractional feed overrides even an unrepresentable integer fallback.
    assert float(parse_futu_bar(dict(huge, hp_volume=1.5), req.bar_type).volume) == 1.5
    with pytest.raises(BarVolumeOutOfRange):
        parse_futu_bar(dict(row, hp_volume=QUANTITY_MAX + 1.0), req.bar_type)


def test_historical_bar_request_publishes_once_per_timestamp_and_completes_after_delivery(h):
    engine = DataEngine(msgbus=h.msgbus, cache=h.cache, clock=h.clock)
    engine.register_client(h.client)
    rows, completions = [], []
    h.msgbus.subscribe(topic="historical.data.bars.*", handler=rows.append)
    h.rust.get_history_kl.return_value = [
        dict(timestamp=stamp.timestamp(), high_price=110, open_price=100, low_price=90, close_price=close, volume=100)
        for stamp, close in ((END, 100), (START, 99), (END, 101))
    ]

    async def run():
        ready = asyncio.Event()

        def callback(response):
            completions.append((response, len(rows)))
            ready.set()

        request = request_for(h, "bars", callback, limit=0)
        request.params.clear()
        h.msgbus.request(endpoint="DataEngine.request", request=request)
        await asyncio.wait_for(ready.wait(), 2)
        assert not h.msgbus.is_pending_request(request.id)
        ((response, count),) = completions
        assert response.correlation_id == request.id and response.data == [] and count == 2
        assert [(row.ts_event, float(row.close)) for row in rows] == [(START.value, 99), (END.value, 101)]

    try:
        h.run(run())
    finally:
        engine.dispose()


@pytest.mark.parametrize("case", ["empty", "unsupported", "volume_out_of_range", "query_failed"])
def test_bar_result_failure_notice_is_local_and_precedes_the_parent_callback(h, case):
    engine = DataEngine(msgbus=h.msgbus, cache=h.cache, clock=h.clock)
    engine.register_client(h.client)
    received = []
    h.msgbus.subscribe(topic=FutuDataRequestFailure.TOPIC, handler=received.append)
    h.rust.get_history_kl.return_value = []
    if case == "volume_out_of_range":
        h.rust.get_history_kl.return_value = [
            dict(
                timestamp=START.timestamp(), open_price=100, high_price=101, low_price=99,
                close_price=101, volume=int(QUANTITY_MAX) + 1,
            ),
        ]
    elif case == "query_failed":
        h.rust.get_history_kl.side_effect = RuntimeError("sensitive gateway text")

    async def run():
        ready = asyncio.Event()

        def callback(response):
            received.append(response)
            ready.set()

        request = request_for(h, "bars", callback, step=4 if case == "unsupported" else 1)
        request.params.clear()
        request.params["custom"] = "sensitive caller data"
        h.msgbus.request(endpoint="DataEngine.request", request=request)
        await asyncio.wait_for(ready.wait(), 2)
        assert not h.msgbus.is_pending_request(request.id)
        assert received[-1].correlation_id == request.id and received[-1].data == []
        if case == "empty":
            assert len(received) == 1
            return
        notice, _ = received
        assert isinstance(notice, FutuDataRequestFailure)
        assert notice.request_id != notice.correlation_id == request.id
        assert notice.request_type == "RequestBars" and notice.bar_type == request.bar_type
        assert notice.reason == case and "sensitive" not in repr(notice)
        assert "futu_error" not in request.params

    try:
        h.run(run())
    finally:
        engine.dispose()


def test_listener_failure_does_not_prevent_original_response(h):
    def unhealthy(notice):
        raise RuntimeError("local handler failed")

    h.msgbus.subscribe(topic=FutuDataRequestFailure.TOPIC, handler=unhealthy)
    req = request_for(h, "bars", step=4)
    result = collect(h, "bars", req)
    assert result.params["futu_error"] == "unsupported" and not result.data


def test_revised_or_out_of_range_volume_cannot_invalidate_the_selected_history(h):
    valid = dict(timestamp=START.timestamp(), high_price=110, open_price=100, low_price=90, close_price=100, volume=9)
    oversized = dict(valid, volume=int(QUANTITY_MAX) + 1)
    h.rust.get_history_kl.return_value = [
        dict(oversized, timestamp=START.timestamp() - 1),
        oversized,
        valid,
        dict(oversized, timestamp=END.timestamp() + 1),
        {"is_blank": True},
    ]
    result = collect(h, "bars", request_for(h, "bars", limit=0))
    (bar,) = result.data
    assert int(bar.volume) == 9 and bar.ts_event == START.value
    assert "futu_error" not in result.params


def test_history_missing_time_reports_failure_instead_of_appearing_empty(h):
    h.rust.get_history_kl.return_value = [dict(high_price=110, open_price=100, low_price=90, close_price=100, volume=9)]
    result = collect(h, "bars", request_for(h, "bars", limit=0))
    assert result.params["futu_error"] == "query_failed" and not result.data
