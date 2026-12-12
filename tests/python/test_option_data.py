"""Option data from OpenD fields through native Nautilus subscriptions."""

from __future__ import annotations

import asyncio
from unittest.mock import call

import pytest
from nautilus_trader.data.engine import DataEngine
from nautilus_trader.model import data as nt_data
from nautilus_trader.model.data import InstrumentStatus, QuoteTick
from nautilus_trader.model.enums import AssetClass, MarketStatusAction, OptionKind
from nautilus_trader.model.identifiers import InstrumentId

from futu_opend_nt.constants import FUTU_SUB_TYPE_BASIC, FUTU_SUB_TYPE_ORDER_BOOK
from futu_opend_nt.parsing.instruments import parse_option_chain
from futu_opend_nt.parsing.market_data import HAS_OPTION_GREEKS, parse_futu_option_greeks
from futu_opend_nt.providers import FutuInstrumentProvider
from tests.python.fake_opend import FakeOpenD, basic_qot_push, f_bytes, f_double, f_str, f_varint
from tests.python.test_data_live import HK, Harness

OWNER = InstrumentId.from_str("AAPL.NASDAQ")
CODE = "AAPL330518C195000"
IID = InstrumentId.from_str(f"{CODE}.NASDAQ")
ALIAS = InstrumentId.from_str(f"{CODE}.NYSE")
EXPIRY = 2_000_000_000
DATE = "2033-05-18"
BASIC = ([(11, CODE)], [FUTU_SUB_TYPE_BASIC])
BOOK = ([(11, CODE)], [FUTU_SUB_TYPE_ORDER_BOOK])
OPTION = {
    "market": 11,
    "code": CODE,
    "lot_size": 100,
    "strike_price": 195.0,
    "option_owner_code": "AAPL",
    "option_settlement_mode": 2,
    "option_standard_type": 1,
    "expiration_cycle": 2,
}
GREEKS = {
    "option_delta": 0.42,
    "option_gamma": 0.018,
    "option_vega": 0.09,
    "option_theta": -0.064,
    "option_rho": 0.0,
    "option_implied_volatility": 23.5,
    "option_open_interest": 150,
}
QUOTE = {"code": CODE, "market": 11, "cur_price": 2.5, "update_timestamp": 100.0, **GREEKS}


@pytest.fixture
def h(request):
    harness = Harness(**getattr(request, "param", {}))
    harness.rust.connection_generation.return_value = 1
    try:
        yield harness
    finally:
        harness.loop.close()


def test_provider_keeps_series_venue_and_metadata(h):
    put = dict(OPTION, code=CODE.replace("C", "P"), strike_timestamp=None)
    h.rust.get_option_chain.return_value = [
        {
            "strike_timestamp": EXPIRY,
            "option_list": [
                {"call": OPTION, "put": put},
                {"call": dict(OPTION, option_owner_code="OTHER")},
                {"call": dict(OPTION, market=1)},
                {"call": dict(OPTION, option_type=2)},
                {"put": {"code": "MISSING-STRIKE"}},
            ],
        }
    ]
    provider = h.client._instrument_provider
    pair = h.run(provider.load_option_chain_async(OWNER, DATE, DATE))
    h.rust.get_option_chain.assert_called_once_with(
        11, "AAPL", DATE, DATE, None, condition=None, index_option_type=None
    )
    assert [c.option_kind for c in pair] == [OptionKind.CALL, OptionKind.PUT]
    assert pair[0].id == IID
    assert provider.find(IID) is pair[0]
    assert provider.find(ALIAS) is None
    for contract in pair:
        assert contract.id.venue == OWNER.venue
        assert contract.underlying == "AAPL"
        assert contract.expiration_ns == EXPIRY * 10**9
        assert contract.info["option_settlement_mode"] == 2
        assert contract.info["option_standard_type"] == 1
        assert contract.info["expiration_cycle"] == 2
        assert contract.asset_class == AssetClass.EQUITY


def test_index_option_and_per_leg_timestamp():
    index = dict(OPTION, code="SPX330518C195000", option_owner_code="SPX", index_option_type=1, strike_timestamp=EXPIRY)
    chain = [{"strike_timestamp": EXPIRY - 1, "option_list": [{"call": index}]}]
    (contract,) = parse_option_chain(chain, 11, "SPX")
    assert contract.expiration_ns == EXPIRY * 10**9
    assert contract.asset_class == AssetClass.INDEX


def test_native_event_or_legacy_raw_fields():
    event = parse_futu_option_greeks(QUOTE, IID, 123456789)
    assert HAS_OPTION_GREEKS == hasattr(nt_data, "OptionGreeks")
    if not HAS_OPTION_GREEKS:
        assert event is None
        return
    assert isinstance(event, nt_data.OptionGreeks)
    assert event.instrument_id == IID
    assert event.ts_event == event.ts_init == 123456789
    assert [event.delta, event.gamma, event.vega, event.theta, event.rho] == [0.42, 0.018, 0.09, -0.064, 0.0]
    assert event.mark_iv == pytest.approx(0.235)
    assert event.open_interest == 150
    assert event.underlying_price is event.bid_iv is event.ask_iv is None
    assert QUOTE["option_implied_volatility"] == 23.5
    for value in (None, float("nan"), float("inf"), -1):
        bad = dict(QUOTE, option_implied_volatility=value, option_open_interest=value)
        reduced = parse_futu_option_greeks(bad, IID, 1)
        assert reduced.mark_iv is reduced.open_interest is None
    zero = parse_futu_option_greeks(dict(QUOTE, option_implied_volatility=0, option_open_interest=0), IID, 1)
    assert zero.mark_iv == zero.open_interest == 0


@pytest.mark.parametrize("bad", [None, float("nan"), float("-inf"), "N/A"])
def test_does_not_invent_greeks(bad):
    assert parse_futu_option_greeks(dict(QUOTE, option_rho=bad), IID, 1) is None
    assert parse_futu_option_greeks({"code": "AAPL"}, IID, 1) is None


@pytest.mark.parametrize("status", [10, 11, 12, 13])
def test_status_transitions_do_not_infer_market_open(h, status):
    c = h.client
    h.run(c._subscribe_instrument_status(IID))
    for raw, suspended in [
        (1, False),
        (9, False),
        (9, True),
        (0, False),
        (1, False),
        (1, False),
        (0, True),
        (status, True),
        (status, False),
    ]:
        c._handle_push_basic_qot([dict(QUOTE, sec_status=raw, is_suspended=suspended)])
    assert all(isinstance(item, InstrumentStatus) for item in h.data)
    assert [(item.action, item.is_trading) for item in h.data] == [
        (MarketStatusAction.SUSPEND, False),
        (MarketStatusAction.NONE, None),
        (MarketStatusAction.SUSPEND, False),
        (MarketStatusAction.NOT_AVAILABLE_FOR_TRADING, False),
    ]
    h.run(c._unsubscribe_instrument_status(IID))
    assert not c._last_status
    c._handle_push_basic_qot([dict(QUOTE, sec_status=9)])
    assert len(h.data) == 4


def test_failed_subscriptions_can_be_retried_and_no_stock_greeks(h):
    c = h.client
    h.run(c._subscribe_option_greeks(HK.id))
    h.rust.subscribe.assert_not_called()
    h.rust.subscribe.side_effect = RuntimeError("quota exhausted")
    c._add_subscription_instrument_status(IID)
    h.run(c._subscribe_instrument_status(IID))
    assert IID not in c.subscribed_instrument_status()
    c._add_subscription_quote_ticks(IID)
    h.run(c._subscribe_quote_ticks(IID))
    assert IID not in c.subscribed_quote_ticks()
    if HAS_OPTION_GREEKS:
        c._add_subscription_option_greeks(IID)
        h.run(c._subscribe_option_greeks(IID))
        assert IID not in c.subscribed_option_greeks()
    assert not c._desired_streams()
    h.rust.subscribe.side_effect = None
    h.run(c._subscribe_instrument_status(IID))
    assert IID in c._status_ids


def test_shared_basic_reconnect_and_alias_routing(h):
    c = h.client
    h.run(c._subscribe_instrument_status(ALIAS))
    h.run(c._subscribe_instrument_status(IID))
    h.run(c._subscribe_option_greeks(IID))
    h.rust.subscribe.assert_called_once_with(*BASIC, True)
    h.rust.connection_generation.return_value = 2
    h.run(c._restore_subscriptions())
    h.run(c._restore_subscriptions())
    assert h.rust.subscribe.call_args_list == [call(*BASIC, True)] * 2
    assert c._restored_generation == 2
    h.run(c._unsubscribe_instrument_status(IID))
    c._handle_push_basic_qot([{}, dict(QUOTE, option_theta=None), dict(QUOTE, sec_status=9)])
    statuses = [x for x in h.data if isinstance(x, InstrumentStatus)]
    assert [x.instrument_id for x in statuses] == [ALIAS]
    assert not any(isinstance(x, QuoteTick) for x in h.data)
    h.run(c._unsubscribe_instrument_status(ALIAS))
    if HAS_OPTION_GREEKS:
        greeks = [x for x in h.data if isinstance(x, nt_data.OptionGreeks)]
        assert [x.instrument_id for x in greeks] == [IID]
        assert greeks[0].ts_init == greeks[0].ts_event > 100 * 10**9
        assert h.rust.subscribe.call_count == 2
    h.run(c._unsubscribe_option_greeks(IID))
    assert h.rust.subscribe.call_args_list == [call(*BASIC, True)] * 2 + [call(*BASIC, False)]
    assert not c._active_streams


@pytest.mark.parametrize("h", [{"allow_synthetic_quotes": True}], indirect=True)
def test_quote_fallback_shares_basic_until_final_consumer(h):
    c = h.client
    h.run(c._subscribe_instrument_status(IID))
    h.rust.subscribe.side_effect = [RuntimeError("no order book"), None]
    h.run(c._subscribe_quote_ticks(IID))
    h.run(c._unsubscribe_instrument_status(IID))
    c._handle_push_basic_qot([dict(QUOTE, price_spread=0.01, volume=12)])
    assert len(h.data) == 1 and isinstance(h.data[0], QuoteTick)
    h.run(c._unsubscribe_quote_ticks(IID))
    assert h.rust.subscribe.call_args_list == [call(*BASIC, True), call(*BOOK, True), call(*BASIC, False)]


@pytest.mark.skipif(not HAS_OPTION_GREEKS, reason="Native option chains require the Nautilus option data API")
@pytest.mark.parametrize("all_cached", [False, True])
def test_engine_emits_real_chain_slice_and_releases_each_stream_once(h, all_cached):
    from nautilus_trader.core import nautilus_pyo3 as p
    from nautilus_trader.core.uuid import UUID4
    from nautilus_trader.data.messages import SubscribeOptionChain, UnsubscribeOptionChain

    c = h.client
    del c._handle_data
    engine = DataEngine(msgbus=h.msgbus, cache=h.cache, clock=h.clock)
    engine.register_client(c)
    engine.register_venue_routing(c, IID.venue)
    series = p.OptionSeriesId("NASDAQ", "AAPL", "USD", EXPIRY * 10**9)
    strike = p.Price.from_str("195.00")
    chain = [{"strike_timestamp": EXPIRY, "option_list": [{"call": OPTION}]}]
    (contract,) = parse_option_chain(chain, 11, "AAPL", venue=IID.venue)
    h.cache.add_instrument(contract)
    h.msgbus.subscribe(topic="data.*", handler=h.data.append)

    async def execute(cls, **params):
        engine.execute(cls(series_id=series, client_id=c.id, venue=IID.venue, command_id=UUID4(), ts_init=1, **params))
        # An empty forward-price response can schedule a second batch of tasks.
        while pending := [task for task in c._tasks if not task.done()]:
            await asyncio.gather(*pending)

    try:
        h.run(
            execute(
                SubscribeOptionChain,
                strike_range=None if all_cached else p.StrikeRange.fixed([strike]),
                snapshot_interval_ms=None,
            )
        )
        assert c.subscribed_option_greeks() == c.subscribed_instrument_status() == [IID]
        assert h.rust.subscribe.call_args_list == [call(*BOOK, True), call(*BASIC, True)]
        c._handle_push_basic_qot([QUOTE])
        c._handle_push_order_book(
            {"market": 11, "code": CODE, "bids": [{"price": 1, "volume": 2}], "asks": [{"price": 1.1, "volume": 3}]}
        )
        result = next(x for x in h.data if isinstance(x, p.OptionChainSlice))
        assert result.series_id == series
        assert result.get_call_greeks(strike).mark_iv == pytest.approx(0.235)
        assert result.get_call_greeks(strike).underlying_price is None
        assert str(result.get_call_quote(strike).instrument_id) == str(IID)
        h.run(execute(UnsubscribeOptionChain))
        assert h.rust.subscribe.call_args_list[2:] == [call(*BOOK, False), call(*BASIC, False)]
        assert not c._desired_streams()
    finally:
        engine.dispose()


def test_matching_precision_without_instrument_cache():
    from futu_opend_nt.parsing.market_data import parse_futu_quote_tick, parse_order_book_to_quote_tick

    snap = {"bid_price": 2.5, "ask_price": 2.51, "bid_vol": 12, "ask_vol": 1.5}
    book = {"bids": [{"price": 2.5, "volume": 12}], "asks": [{"price": 2.51, "volume": 1.5}]}
    for tick in [parse_futu_quote_tick(snap, IID, 1), parse_order_book_to_quote_tick(book, IID, 1)]:
        assert (str(tick.bid_price), str(tick.ask_price)) == ("2.50", "2.51")
        assert (str(tick.bid_size), str(tick.ask_size)) == ("12.0", "1.5")


@pytest.fixture
def wire():
    client = pytest.importorskip("futu_opend_nt._rust").PyFutuClient()
    server = FakeOpenD().start()
    try:
        client.connect("127.0.0.1", server.port, "option-data-test", 100, request_timeout_secs=2)
        yield client, server
    finally:
        client.disconnect()
        server.stop()


def _response(record):
    return f_varint(1, 0) + f_bytes(4, f_bytes(1, record))


def _security(code):
    return f_varint(1, 11) + f_str(2, code)


def _option_stats(offset):
    fields = f_double(1 + offset, 195) + f_varint(2 + offset, 100) + f_varint(3 + offset, 150)
    for tag, value in enumerate((23.5, 2.0, 0.42, 0.018, 0.09, -0.064, 0.0), start=4 + offset):
        fields += f_double(tag, value)
    return fields


def test_quote_query_and_push_and_snapshot_agree_over_tcp(wire):
    client, server = wire
    basic_extra = _option_stats(0) + f_varint(12, 8) + f_double(16, 100) + f_double(17, 100.5)
    body = basic_qot_push(CODE, 2.5, 11, extra=f_bytes(16, basic_extra) + f_varint(21, 1))
    server.handlers[3004] = lambda _: body
    channel = client.start_push([3005])
    (queried,) = client.get_basic_qot([(11, CODE)])
    server.push(3005, body)
    assert client.poll_push(channel, 2000)["data"] == [queried]
    assert queried["is_suspended"] is False
    assert queried["sec_status"] == 1
    basic = (
        f_bytes(1, _security(CODE))
        + f_varint(2, 8)
        + f_varint(3, 0)
        + f_str(4, DATE)
        + f_varint(5, 100)
        + f_double(6, 0.01)
        + f_str(7, DATE)
        + b"".join(f_double(tag, 2.5) for tag in range(8, 13))
        + f_varint(13, 1)
        + f_double(14, 2.5)
        + f_double(15, 0.5)
        + f_varint(39, 1)
    )
    extra = (
        f_varint(1, 1)
        + f_bytes(2, _security("AAPL"))
        + f_str(3, DATE)
        + _option_stats(3)
        + f_double(14, EXPIRY)
        + f_varint(17, 8)
        + f_double(21, 100)
        + f_double(22, 100.5)
    )
    server.handlers[3203] = lambda _: _response(f_bytes(1, basic) + f_bytes(4, extra))
    (snapshot,) = client.get_security_snapshot([(11, CODE)])
    assert snapshot["option_owner_code"] == "AAPL"
    assert snapshot["option_owner_market"] == 11
    assert snapshot["strike_timestamp"] == EXPIRY
    assert snapshot["is_suspended"] is snapshot["is_suspend"] is False
    assert snapshot["sec_status"] == 1
    expected = {
        **GREEKS,
        "option_strike_price": 195,
        "option_contract_size": 100,
        "option_contract_size_float": 100.5,
        "option_premium": 2,
        "option_expiry_date_distance": 8,
        "option_contract_multiplier": 100,
        "option_net_open_interest": None,
    }
    for key, value in expected.items():
        assert queried[key] == snapshot[key] == value, key
    server.handlers[3004] = lambda _: basic_qot_push("AAPL", market=11)
    (equity,) = client.get_basic_qot([(11, "AAPL")])
    assert not any(key.startswith("option_") for key in equity)


def test_option_chain_call_and_put_from_wire(wire, h):
    client, server = wire
    legs = b""
    for kind, code in enumerate((CODE, CODE.replace("C", "P")), start=1):
        basic = (
            f_bytes(1, _security(code))
            + f_varint(2, kind)
            + f_varint(3, 100)
            + f_varint(4, 8)
            + f_str(5, code)
            + f_str(6, "2033-02-01")
        )
        option = (
            f_varint(1, kind)
            + f_bytes(2, _security("AAPL"))
            + f_str(3, DATE)
            + f_double(4, 195)
            + f_varint(5, 0)
            + f_str(6, "US")
            + f_varint(9, 2)
            + f_varint(10, 1)
            + f_varint(11, 2)
        )
        legs += f_bytes(kind, f_bytes(1, basic) + f_bytes(3, option))
    response = _response(f_str(1, DATE) + f_bytes(2, legs) + f_double(3, EXPIRY))
    requests = []
    server.handlers[3209] = lambda body: requests.append(body) or response
    provider = FutuInstrumentProvider(client)
    contracts = h.run(provider.load_option_chain_async(OWNER, DATE, DATE))
    assert requests == [f_bytes(1, f_bytes(1, _security("AAPL")) + f_str(4, DATE) + f_str(5, DATE))]
    assert [c.option_kind for c in contracts] == [OptionKind.CALL, OptionKind.PUT]
    assert contracts[0].id == IID
    for contract in contracts:
        assert contract.info["option_settlement_mode"] == 2
        assert contract.info["expiration_cycle"] == 2
        assert contract.info["is_suspended"] is False
        assert contract.expiration_ns == EXPIRY * 10**9
        assert int(contract.multiplier) == 100


def test_expiration_lookup_and_chain_filters_stay_on_gateway(wire, h):
    client, server = wire
    owner = InstrumentId.from_str("SPX.NYSE")
    provider = FutuInstrumentProvider(client)
    expiry = f_str(1, DATE) + f_double(2, EXPIRY) + f_varint(3, 8) + f_varint(4, 2)
    requests = []
    server.handlers[3224] = lambda body: requests.append(body) or _response(expiry)
    server.handlers[3209] = lambda body: requests.append(body) or f_varint(1, 0) + f_bytes(4, b"")
    dates = h.run(provider.get_option_expirations_async(owner, index_option_type=2))
    assert dates == [{"strike_time": DATE, "strike_timestamp": EXPIRY, "option_expiry_date_distance": 8, "cycle": 2}]
    assert not provider.list_all()
    h.run(
        provider.load_all_async(
            {
                "option_chains": [
                    {
                        "instrument_id": "SPX.NYSE",
                        "begin": DATE,
                        "end": DATE,
                        "option_type": 1,
                        "condition": 2,
                        "index_option_type": 2,
                    }
                ]
            }
        )
    )
    owner_field = f_bytes(1, _security("SPX"))
    assert requests == [
        f_bytes(1, owner_field + f_varint(2, 2)),
        f_bytes(1, owner_field + f_varint(2, 1) + f_varint(3, 2) + f_str(4, DATE) + f_str(5, DATE) + f_varint(6, 2)),
    ]


@pytest.mark.parametrize("symbol", ["AAPL.UNKNOWN", "(1)AAPL330518C195000___((1))AAPL330518C200000.NASDAQ"])
def test_invalid_chain_underlying_does_not_reach_opend(h, symbol):
    owner = InstrumentId.from_str(symbol)
    provider = h.client._instrument_provider
    with pytest.raises(ValueError, match="underlying"):
        h.run(provider.get_option_expirations_async(owner))
    with pytest.raises(ValueError, match="underlying"):
        h.run(provider.load_option_chain_async(owner, DATE, DATE))
    assert not h.rust.method_calls
