"""Market trade prints and bars received from quote protocols, without an account."""

from datetime import UTC, datetime

import pytest
from nautilus_trader.model.data import BarType
from nautilus_trader.model.identifiers import InstrumentId

from futu_opend_nt.data import _TICKER_WINDOW
from futu_opend_nt.parsing.market_data import parse_futu_bar, parse_futu_trade_tick
from tests.python.fake_opend import FakeOpenD, f_bytes, f_double, f_str, f_varint
from tests.python.test_data_live import HK, IID, Harness, kl_push
from tests.python.test_data_requests import START, collect, request_for
from tests.python.test_stream_lifecycle import BAR, ticker, trades

SEQUENCE = 2**53 + 5


@pytest.fixture
def h():
    harness = Harness()
    harness.rust.connection_generation.return_value = 1
    try:
        yield harness
    finally:
        harness.loop.close()


def test_duplicate_cache_and_out_of_order_recovery_preserve_distinct_prints(h):
    c = h.client
    h.run(c._subscribe_trade_ticks(IID))
    c._handle_push_ticker(trades(ticker(SEQUENCE), ticker(SEQUENCE + 2)))
    h.rust.connection_generation.return_value = 2
    h.run(c._restore_subscriptions())
    c._handle_push_ticker(
        trades(
            ticker(SEQUENCE + 2, push_data_type=3),
            ticker(SEQUENCE + 1, push_data_type=2),
            ticker(SEQUENCE, push_data_type=2),
            ticker(SEQUENCE, timestamp=1718486400.0),
        )
    )
    assert [t.trade_id.value for t in h.data] == [str(SEQUENCE + n) for n in (0, 2, 1, 0)]
    h.run(c._unsubscribe_trade_ticks(IID))
    assert not c._recent_trades


def test_replay_memory_is_bounded_and_does_not_guess_from_price_or_time(h):
    c = h.client
    h.run(c._subscribe_trade_ticks(IID))
    c._handle_push_ticker(trades(*(ticker(i) for i in range(1, _TICKER_WINDOW + 3))))
    assert len(c._recent_trades[IID]) == _TICKER_WINDOW
    h.data.clear()
    c._handle_push_ticker(trades(ticker(1), ticker(0), ticker(0), ticker(10)))
    assert len(h.data) == 3
    assert h.data[0].trade_id.value == "1"


def test_query_is_chronological_deduplicated_and_independent_of_stream(h):
    c = h.client
    h.run(c._subscribe_trade_ticks(IID))
    first = ticker(1, timestamp=START.timestamp())
    second = ticker(2, timestamp=START.timestamp() + 1)
    c._handle_push_ticker(trades(first))
    h.rust.get_ticker.return_value = [second, first, second]
    for _ in range(2):
        result = collect(h, "trade_ticks", request_for(h, "trades", limit=10))
        assert [v.trade_id.value for v in result.data] == ["1", "2"]
    c._handle_push_ticker(trades(second, first))
    assert [t.trade_id.value for t in h.data] == ["1", "2"]


def test_same_ticker_fans_out_once_per_requested_us_venue(h):
    c = h.client
    venues = [InstrumentId.from_str("AAPL." + venue) for venue in ("NYSE", "NASDAQ")]
    for iid in venues:
        h.run(c._subscribe_trade_ticks(iid))
    msg = dict(trades(ticker(99)), market=11, code="AAPL")
    c._handle_push_ticker(msg)
    c._handle_push_ticker(msg)
    assert {t.instrument_id for t in h.data} == set(venues)
    assert len(h.data) == 2
    h.run(c._unsubscribe_trade_ticks(venues[0]))
    assert set(c._recent_trades) == {venues[1]}


def test_bad_rows_and_zero_volume_do_not_poison_a_later_valid_print(h):
    c = h.client
    h.run(c._subscribe_trade_ticks(IID))
    c._handle_push_ticker(
        trades(
            None,
            ticker(2, hp_volume=-0.1),
            ticker(2, hp_volume=0),
            ticker(2, hp_volume=float("nan")),
            ticker(2, price=None),
            ticker(2, price=float("inf")),
            ticker(2, timestamp=None, time="invalid"),
            ticker(2, volume=1, hp_volume=1.59, price=345.23456),
        )
    )
    assert len(h.data) == 1
    tick = h.data[0]
    assert str(tick.size) == "1.59"
    assert str(tick.price) == "345.23456"
    assert HK.size_precision == 0
    assert HK.price_precision == 3


@pytest.mark.parametrize(
    ("iid", "local", "utc_hour"),
    [
        (IID, "2026-01-02 09:30:00.125", 1),
        (InstrumentId.from_str("AAPL.NASDAQ"), "2026-01-02 09:30:00.125", 14),
        (InstrumentId.from_str("AAPL.NYSE"), "2026-07-02 09:30:00.125", 13),
    ],
)
def test_market_time_fallback_for_bars_and_trades(iid, local, utc_hour):
    expected = datetime.fromisoformat(local).replace(hour=utc_hour, tzinfo=UTC)
    ns = int(expected.timestamp()) * 1_000_000_000 + 125_000_000
    trade = parse_futu_trade_tick(ticker(95, timestamp=None, time=local, hp_volume=None), iid, 100)
    assert trade.ts_event == ns and trade.ts_init == 100
    assert str(trade.size) == "100"
    bt = BarType.from_str(f"{iid}-1-MINUTE-LAST-EXTERNAL")
    row = dict(kl_push(None, 345.2)["kl_list"][0], time=local)
    assert parse_futu_bar(row, bt).ts_event == ns


@pytest.mark.parametrize("wall", ["2026-11-01 01:30:00", "2026-03-08 02:30:00"])
def test_ambiguous_market_times_require_an_epoch_timestamp(wall):
    iid = InstrumentId.from_str("AAPL.NASDAQ")
    row = ticker(9, timestamp=None, time=wall)
    with pytest.raises(ValueError, match="market time"):
        parse_futu_trade_tick(row, iid, 999)
    tick = parse_futu_trade_tick(dict(row, timestamp=1718400000.123), iid, 999)
    assert tick.ts_event == 1718400000123000000


def test_incomplete_bars_are_never_published_as_zero_prices_and_negative_volume(h):
    h.run(h.client._subscribe_bars(BAR))
    msg = kl_push(1718400000, 345.21345)
    valid = dict(msg["kl_list"][0], hp_volume=0.125)
    msg["kl_list"] = [dict(valid, close_price=None), dict(valid, hp_volume=-5), valid]
    h.client._handle_push_kl(msg)
    h.client._handle_push_kl(kl_push(1718400060, 345.3))
    assert len(h.data) == 1
    assert str(h.data[0].close) == "345.21345"
    assert str(h.data[0].volume) == "0.125"
    h.rust.get_history_kl.return_value = [valid, dict(valid, high_price=None)]
    result = collect(h, "bars", request_for(h, "bars", limit=20))
    assert result.data == [] and result.params["futu_error"] == "query_failed"


def test_low_level_pushes_and_queries_retain_the_same_raw_fields():
    client = pytest.importorskip("futu_opend_nt._rust").PyFutuClient()
    server = FakeOpenD().start()
    label = "2026-01-02 09:30:00.125"
    sec = f_varint(1, 1) + f_str(2, "00700")
    trade = (
        f_str(1, label)
        + f_varint(2, SEQUENCE)
        + f_varint(3, 1)
        + f_double(4, 345.1234)
        + f_varint(5, 1)
        + f_double(6, 548.75)
        + f_varint(8, 8)
        + f_varint(9, 12)
        + f_varint(10, 2)
        + f_double(12, 1.59)
    )
    bar = (
        f_str(1, label)
        + f_varint(2, 0)
        + f_double(3, 346.1)
        + f_double(4, 345.2)
        + f_double(5, 345)
        + f_double(6, 345.1234)
        + f_varint(8, 0)
        + f_double(14, 0.125)
    )

    def reply(data):
        return f_varint(1, 0) + f_bytes(4, data)

    tick_payload = reply(f_bytes(1, sec) + f_bytes(2, trade))
    bar_payload = reply(f_bytes(1, sec) + f_bytes(2, bar))
    server.handlers[3010] = lambda _: tick_payload
    server.handlers[3006] = server.handlers[3103] = lambda _: bar_payload
    try:
        client.connect("127.0.0.1", server.port, "hp-test", 100, request_timeout_secs=2)
        channel = client.start_push([3011, 3007])
        server.push(3011, tick_payload)
        server.push(3007, reply(f_varint(1, 1) + f_varint(2, 1) + f_bytes(3, sec) + f_bytes(4, bar)))
        prints = client.poll_push(channel, 2000)["data"]["tickers"]
        bars = client.poll_push(channel, 2000)["data"]["kl_list"]
        assert prints == client.get_ticker(1, "00700")
        assert prints[0]["volume"] == 1 and prints[0]["hp_volume"] == 1.59
        assert prints[0]["sequence"] == SEQUENCE
        assert prints[0]["type"] == 8 and prints[0]["type_sign"] == 12
        assert prints[0]["push_data_type"] == 2
        assert bars == client.get_kl(1, "00700", 1, 1)
        assert bars == client.get_history_kl(1, "00700", 1, 1, "2026-01-02", "2026-01-03")
        assert bars[0]["volume"] == 0 and bars[0]["hp_volume"] == 0.125
        assert bars[0]["time"] == prints[0]["time"] == label
        assert parse_futu_trade_tick(prints[0], IID, 99, HK).ts_event == parse_futu_bar(bars[0], BAR, HK).ts_event
    finally:
        client.disconnect()
        server.stop()
