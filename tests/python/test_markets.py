"""Read-only market phase and exchange calendar queries."""

from __future__ import annotations

from datetime import date, datetime
from types import SimpleNamespace

import pytest
from nautilus_trader.model.identifiers import InstrumentId

from futu_opend_nt import FutuMarketState, FutuTradingDay, limits
from tests.python.fake_opend import FakeOpenD, error_response, f_bytes, f_double, f_str, f_varint, ok_empty_response
from tests.python.test_data_live import IID, Harness
from tests.python.test_shared_quotes import peer

US = InstrumentId.from_str("AAPL.NASDAQ")
ALIAS = InstrumentId.from_str("AAPL.NYSE")
UNKNOWN = InstrumentId.from_str("AAPL.OTHER")
SPREAD = InstrumentId.from_str("(1)AAPL270115C195000___((1))AAPL270115C200000.NASDAQ")
FIRST = date(2026, 2, 16)
LAST = date(2026, 2, 20)
SECURITY = f_varint(1, 11) + f_str(2, "AAPL")


@pytest.fixture
def h():
    h = Harness()
    h.rust.is_connected.return_value = True
    h.rust.connection_generation.return_value = 1
    h.rust.request_trade_date.return_value = []
    yield h
    h.run(h.loop.shutdown_default_executor())
    h.loop.close()


def state(market=11, code="AAPL", number=37, name="Apple"):
    return {"market": market, "code": code, "market_state": number, "name": name}


def test_states_resolve_aliases_preserve_duplicates_and_restore_request_order(h):
    h.rust.get_market_state.return_value = [state(1, "00700", 4, "腾讯控股"), state()]
    rows = h.run(h.client.query_market_states(iter([US, IID, ALIAS, US])))
    assert rows == [
        FutuMarketState(US, "Apple", 37),
        FutuMarketState(IID, "腾讯控股", 4),
        FutuMarketState(ALIAS, "Apple", 37),
        FutuMarketState(US, "Apple", 37),
    ]
    assert rows[0].state_name == "OVERNIGHT"
    assert rows[1].state_name == "REST"
    h.rust.get_market_state.assert_called_once_with([(11, "AAPL"), (1, "00700")])
    h.rust.subscribe.assert_not_called()
    assert not h.data


def test_state_batches_by_unique_security_after_validation(h):
    ids = [InstrumentId.from_str(f"S{i}.NASDAQ") for i in range(401)]
    h.rust.get_market_state.side_effect = lambda batch: [state(m, c) for m, c in reversed(batch)]
    assert h.run(h.client.query_market_states([])) == []
    with pytest.raises(ValueError):
        h.run(h.client.query_market_states(ids + [UNKNOWN]))
    h.rust.get_market_state.assert_not_called()
    rows = h.run(h.client.query_market_states(ids + ids))
    assert [x.instrument_id for x in rows] == ids + ids
    assert [len(c.args[0]) for c in h.rust.get_market_state.call_args_list] == [400, 1]


@pytest.mark.parametrize(("number", "expected"), [(0, "NONE"), (19, "HK_CAS"), (33, "OVERNIGHT_BEGIN"), (401, None)])
def test_status_name_never_defaults_unknown_to_closed(h, number, expected):
    h.rust.get_market_state.return_value = [state(number=number)]
    (row,) = h.run(h.client.query_market_states([US]))
    assert row.market_state == number
    assert row.state_name == expected


@pytest.mark.parametrize(
    "bad",
    [
        [],
        [state(code="NVDA")],
        [state(market=1)],
        [state(), state()],
        [state(number=None)],
        [state(number=True)],
        [state(name=None)],
    ],
)
def test_incomplete_or_mismatched_state_is_an_error(h, bad):
    h.rust.get_market_state.return_value = bad
    with pytest.raises(ValueError):
        h.run(h.client.query_market_states([US]))


@pytest.mark.parametrize("iid", [UNKNOWN, SPREAD, "AAPL.NASDAQ"])
def test_non_securities_rejected_before_query(h, iid):
    with pytest.raises((ValueError, TypeError)):
        h.run(h.client.query_market_states([US, iid]))
    with pytest.raises((ValueError, TypeError)):
        h.run(h.client.query_trading_days(FIRST, LAST, instrument_id=iid))
    assert not h.rust.method_calls


def test_per_security_calendar_preserves_missing_values_and_half_days(h):
    h.rust.request_trade_date.return_value = [
        {"time": "2026-02-20", "trade_date_type": 2},
        {"time": "2026-02-18", "trade_date_type": 0, "timestamp": 1771372800.0},
        {"time": "2026-02-16", "trade_date_type": 1},
        {"time": "2026-02-17", "trade_date_type": None},
        {"time": "2026-02-19", "trade_date_type": 73},
    ]
    days = h.run(h.client.query_trading_days(FIRST, LAST, instrument_id=US))
    assert days[0] == FutuTradingDay(FIRST, 1, None)
    assert days[2].timestamp == 1771372800.0
    assert days[3].trade_date_type == 73
    assert days[-1].date == LAST
    assert [d.type_name for d in days] == ["MORNING", None, "WHOLE", None, "AFTERNOON"]
    h.rust.request_trade_date.assert_called_once_with(0, "2026-02-16", "2026-02-20", (11, "AAPL"))
    h.rust.subscribe.assert_not_called()


@pytest.mark.parametrize(
    ("number", "market"), enumerate(["HK", "US", "CN", "NT", "ST", "JP_FUTURE", "SG_FUTURE", "SG", "MY", "JP"], start=1)
)
def test_calendar_market_uses_independent_enum_and_allows_empty_dates(h, market, number):
    assert h.run(h.client.query_trading_days(FIRST, FIRST, market=market)) == []
    h.rust.request_trade_date.assert_called_once_with(number, "2026-02-16", "2026-02-16", None)


@pytest.mark.parametrize(
    "args",
    [
        (FIRST, LAST, {}),
        (FIRST, LAST, {"market": "US", "instrument_id": US}),
        (FIRST, LAST, {"market": "NASDAQ"}),
        (FIRST, LAST, {"market": 11}),
        (LAST, FIRST, {"market": "US"}),
        (datetime(2026, 2, 16), LAST, {"instrument_id": US}),
        ("2026-02-16", LAST, {"market": "US"}),
    ],
)
def test_invalid_calendar_request_does_not_reach_gateway(h, args):
    first, last, kw = args
    with pytest.raises((TypeError, ValueError)):
        h.run(h.client.query_trading_days(first, last, **kw))
    assert not h.rust.method_calls


@pytest.mark.parametrize(
    "bad",
    [
        [{}],
        [{"time": "2026-02-15"}],
        [{"time": "2026-02-21"}],
        [{"time": "20260216"}],
        [{"time": "2026-02-16"}] * 2,
        [{"time": "2026-02-16", "trade_date_type": False}],
        [{"time": "2026-02-16", "timestamp": float("nan")}],
    ],
)
def test_malformed_calendar_fails_whole_request(h, bad):
    h.rust.request_trade_date.return_value = bad
    with pytest.raises(ValueError):
        h.run(h.client.query_trading_days(FIRST, LAST, market="HK"))


@pytest.mark.parametrize("kind", ["states", "days"])
def test_stale_session_results_rejected(h, kind):
    def replace(*_):
        h.rust.connection_generation.return_value += 1
        return []

    h.rust.request_trade_date.side_effect = h.rust.get_market_state.side_effect = replace
    with pytest.raises(ConnectionError):
        if kind == "states":
            h.run(h.client.query_market_states([US]))
        else:
            h.run(h.client.query_trading_days(FIRST, LAST, market="US"))


@pytest.mark.parametrize("kind", ["states", "days"])
def test_replaced_consumer_cannot_query_after_a_quota_wait(h, kind):
    async def replace():
        h.client._quote_owner = object()

    h.client._conn.market_state_limit.acquire = h.client._conn.trading_days_limit.acquire = replace
    with pytest.raises(ConnectionError):
        if kind == "states":
            h.run(h.client.query_market_states([US]))
        else:
            h.run(h.client.query_trading_days(FIRST, LAST, market="US"))
    h.rust.get_market_state.assert_not_called()
    h.rust.request_trade_date.assert_not_called()


def test_limits_shared_by_data_consumers_and_independent_by_endpoint(h, monkeypatch):
    clock = 0.0
    delays = []

    async def advance(seconds):
        nonlocal clock
        delays.append(seconds)
        clock += seconds

    monkeypatch.setattr(limits, "monotonic", lambda: clock)
    monkeypatch.setattr(limits, "asyncio", SimpleNamespace(sleep=advance))
    second = peer(h)
    h.rust.get_market_state.return_value = [state()]
    for _ in range(10):
        h.run(h.client.query_market_states([US]))
    for _ in range(30):
        h.run(h.client.query_trading_days(FIRST, LAST, market="HK"))
    assert not delays
    clock = 3.0
    h.run(second.query_market_states([US]))
    assert delays == [27.0]
    for _ in range(30):
        h.run(h.client.query_trading_days(FIRST, LAST, market="HK"))
    h.run(second.query_trading_days(FIRST, LAST, market="HK"))
    assert delays == [27.0, 30.0]


@pytest.fixture
def gateway():
    client = pytest.importorskip("futu_opend_nt._rust").PyFutuClient()
    server = FakeOpenD().start()
    try:
        client.connect("127.0.0.1", server.port, "markets", 100, request_timeout_secs=2)
        yield client, server
    finally:
        client.disconnect()
        server.stop()


def reply(row):
    return f_varint(1, 0) + f_bytes(4, f_bytes(1, row))


def test_calendar_and_status_round_trip_use_separate_market_namespaces(gateway):
    client, server = gateway
    sent = []
    result = reply(f_bytes(1, SECURITY) + f_str(2, "Apple") + f_varint(3, 37))
    server.handlers[3223] = lambda body: sent.append(body) or result
    calendar = reply(f_str(1, "2026-02-16") + f_double(2, 1771232400.0) + f_varint(3, 0))
    server.handlers[3219] = lambda body: sent.append(body) or calendar
    assert client.get_market_state([(11, "AAPL")]) == [state()]
    for market, sec in [(0, (11, "AAPL")), (2, None)]:
        assert client.request_trade_date(market, FIRST.isoformat(), LAST.isoformat(), sec) == [
            {"time": "2026-02-16", "timestamp": 1771232400.0, "trade_date_type": 0}
        ]
    dates = f_str(2, FIRST.isoformat()) + f_str(3, LAST.isoformat())
    assert sent == [
        f_bytes(1, f_bytes(1, SECURITY)),
        f_bytes(1, f_varint(1, 0) + dates + f_bytes(4, SECURITY)),
        f_bytes(1, f_varint(1, 2) + dates),
    ]
    assert [p for p, _ in server.received if p != 1004] == [1001, 3223, 3219, 3219]


@pytest.mark.parametrize("response", [f_varint(1, 0), error_response("rejected")])
def test_broker_failure_never_looks_like_a_holiday(gateway, response):
    client, server = gateway
    server.handlers[3219] = server.handlers[3223] = lambda _: response
    with pytest.raises(RuntimeError):
        client.request_trade_date(1, "2026-02-16", "2026-02-16")
    with pytest.raises(RuntimeError):
        client.get_market_state([(11, "AAPL")])
    server.handlers[3219] = lambda _: ok_empty_response()
    assert client.request_trade_date(1, "2026-02-16", "2026-02-16") == []


@pytest.mark.parametrize("securities", [[], [(0, "AAPL")], [(11, " ")], [(11, "X")] * 401])
def test_native_batch_rejected_before_network(gateway, securities):
    client, server = gateway
    with pytest.raises(ValueError):
        client.get_market_state(securities)
    assert [p for p, _ in server.received if p != 1004] == [1001]


def test_wire_state_requires_exact_security_and_explicit_code(gateway):
    client, server = gateway
    partial = f_bytes(1, SECURITY) + f_str(2, "Apple")
    server.handlers[3223] = lambda _: reply(partial)
    with pytest.raises(RuntimeError, match="missing market state code"):
        client.get_market_state([(11, "AAPL")])
    server.handlers[3223] = lambda _: reply(partial + f_varint(3, 0))
    assert client.get_market_state([(11, "AAPL")]) == [state(number=0)]
    with pytest.raises(RuntimeError, match="unexpected"):
        client.get_market_state([(11, "NVDA")])
