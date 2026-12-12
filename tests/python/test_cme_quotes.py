"""Dated CME Bitcoin futures. No real gateway, subscriptions or orders."""

import argparse
import asyncio
import json
from decimal import Decimal
from unittest.mock import MagicMock, call

import pytest
from nautilus_trader.model.data import Bar, BarType, QuoteTick, TradeTick
from nautilus_trader.model.enums import AssetClass
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.instruments import Equity, FuturesContract
from nautilus_trader.model.objects import Price, Quantity

from futu_opend_nt.cli import _instrument_id, main
from futu_opend_nt.common import instrument_id_to_futu_security, security_ids
from futu_opend_nt.config import FutuExecClientConfig
from futu_opend_nt.parsing.instruments import parse_futu_instrument
from futu_opend_nt.parsing.orders import wire_order_values
from futu_opend_nt.providers import FutuInstrumentProvider
from tests.python.fake_opend import FakeOpenD, error_response, f_bytes, f_double, f_str, f_varint, global_state_response
from tests.python.test_data_live import Harness, book_push, kl_push
from tests.python.test_quote_sessions import history

BTC = InstrumentId.from_str("BTC2612.CME")
MBT = InstrumentId.from_str("MBT2612.CME")
EXPIRY = 1798092000.0


def metadata(code):
    return dict(
        market=11, code=code, lot_size=0 if code.startswith("MBT") else 5,
        sec_type=10, last_trade_timestamp=EXPIRY, is_main_contract=False,
    )


def contract(code):
    return dict(
        market=11, code=code, exchange="CME", min_var=5.0, quote_currency="USD",
        contract_size=0.1 if code.startswith("MBT") else 5.0, last_trade_timestamp=EXPIRY,
    )


def test_futures_use_their_own_venue_without_claiming_btc_shares_or_the_execution_route():
    assert _instrument_id(str(MBT)) == MBT
    assert instrument_id_to_futu_security(MBT) == (11, "MBT2612")
    assert security_ids(11, "MBT2612") == (MBT,)
    assert "CME" not in FutuExecClientConfig().routing.venues
    assert {str(i) for i in security_ids(11, "BTC")} == {"BTC.NYSE", "BTC.NASDAQ"}
    assert isinstance(parse_futu_instrument(dict(market=11, code="BTC", sec_type=3, lot_size=1)), Equity)
    assert parse_futu_instrument(dict(market=11, code="BTC2612", sec_type=3, lot_size=1)) is None
    assert parse_futu_instrument(metadata("MBT2612")) is None


@pytest.mark.parametrize("symbol", ["BTC.NYSE", "MBT.NASDAQ"])
def test_share_tickers_are_unchanged(symbol):
    iid = _instrument_id(symbol)
    assert instrument_id_to_futu_security(iid) == (11, iid.symbol.value)


@pytest.mark.parametrize("symbol", [
    "BTC.CME", "BTCmain.CME", "BTC2613.CME", "AAPL.CME", "BTC2612.NYSE", "MBT2612.NASDAQ",
    "BTCmain.NYSE", "mbt2612.NASDAQ",
])
def test_unconfirmed_contracts_and_stock_aliases_cannot_be_queried(symbol):
    with pytest.raises(argparse.ArgumentTypeError):
        _instrument_id(symbol)
    assert not instrument_id_to_futu_security(InstrumentId.from_str(symbol))[0]


@pytest.mark.parametrize("symbol", ["MBT2612.CME", "BTC2612.NYSE", "MBT2612.NASDAQ", "BTCmain.NYSE", "mbt2612.NASDAQ"])
def test_no_stock_order_even_if_the_instrument_cache_is_empty(symbol):
    with pytest.raises(ValueError, match="Futures"):
        wire_order_values(InstrumentId.from_str(symbol), None, Quantity.from_int(1), Price.from_int(100), None)


@pytest.mark.parametrize("alteration", [
    {"contract_size": 0}, {"contract_size": float("inf")}, {"contract_size": True},
    {"min_var": 0}, {"min_var": float("nan")}, {"min_var": 0.00000000001},
    {"exchange": "NYSE"}, {"quote_currency": "HKD"}, {"last_trade_timestamp": 42},
    {"origin_code": "MBT2701"}, {"origin_market": 1, "origin_code": "MBT2612"},
    {"contract_size": -1}, {"contract_size": 1e-20}, {"contract_size": 1e40}, {"min_var": 1e40},
    {"last_trade_timestamp": 0}, {"min_var": False}, {"quote_currency": None}, {"exchange": None},
])
def test_invalid_terms_reject_the_complete_batch(alteration):
    client = MagicMock()
    client.get_static_info.return_value = [metadata("BTC2612"), metadata("MBT2612")]
    client.get_future_info.return_value = [contract("MBT2612") | alteration, contract("BTC2612")]
    provider = FutuInstrumentProvider(client)
    with pytest.raises(ValueError):
        asyncio.run(provider.load_ids_async([BTC, MBT]))
    assert not provider.get_all()


@pytest.mark.parametrize("bad", ["missing", "duplicate", "unexpected", "reconnected"])
def test_contract_metadata_requires_an_exact_match_on_the_same_session(bad):
    client = MagicMock()
    client.connection_generation.return_value = 1
    client.get_static_info.return_value = [metadata("MBT2612")]

    def details(_):
        if bad == "reconnected":
            client.connection_generation.return_value = 2
        return {
            "missing": [],
            "duplicate": [contract("MBT2612")] * 2,
            "unexpected": [contract("BTC2612")],
            "reconnected": [contract("MBT2612")],
        }[bad]

    client.get_future_info.side_effect = details
    provider = FutuInstrumentProvider(client)
    with pytest.raises(ConnectionError if bad == "reconnected" else ValueError):
        asyncio.run(provider.load_async(MBT))
    assert not provider.get_all()


def test_missing_contract_terms_do_not_consume_live_quota():
    h = Harness()
    try:
        h.run(h.client._subscribe_trade_ticks(MBT))
        h.run(h.client._subscribe_quote_ticks(MBT))
        h.run(h.client._subscribe_bars(BarType.from_str("MBT2612.CME-1-MINUTE-LAST-EXTERNAL")))
        h.rust.subscribe.assert_not_called()
        assert h.client._desired_streams() == {}
    finally:
        h.loop.close()


def test_cme_tickers_books_and_bars_survive_reconnect_without_equity_session_options():
    h = Harness(us_session="ALL", rehab_type=0)
    try:
        h.rust.connection_generation.return_value = 1
        inst = parse_futu_instrument(metadata("MBT2612") | contract("MBT2612"))
        h.cache.add_instrument(inst)
        bar = BarType.from_str("MBT2612.CME-1-MINUTE-LAST-EXTERNAL")
        h.run(h.client._subscribe_trade_ticks(MBT))
        h.run(h.client._subscribe_quote_ticks(MBT))
        h.run(h.client._subscribe_bars(bar))
        assert history(h, bar).kwargs == {}
        h.rust.server_version.assert_not_called()
        initial = h.rust.subscribe.call_args_list[:]
        expected = [
            call([(11, "MBT2612")], [4], True),
            call([(11, "MBT2612")], [2], True),
            call([(11, "MBT2612")], [11], True, rehab_type=0),
        ]
        assert initial == expected
        h.rust.subscribe.reset_mock()
        h.rust.connection_generation.return_value = 2
        h.run(h.client._restore_subscriptions())
        h.rust.subscribe.assert_has_calls(expected, any_order=True)
        assert h.rust.subscribe.call_count == 3
        key = {"market": 11, "code": "MBT2612"}
        tick = {"price": 90000, "volume": 1, "dir": 1, "sequence": 5, "timestamp": 1797100000.0}
        h.client._handle_push_ticker({**key, "code": "BTC2612", "tickers": [tick]})
        h.client._handle_push_ticker({**key, "tickers": [tick, tick]})
        h.client._handle_push_order_book(book_push(bid=89995, ask=90000) | key)
        for ts, close in [(1797100020, 90000), (1797100020, 90005), (1797100080, 90010)]:
            row = kl_push(ts, close) | key | {"rehab_type": 0}
            row["kl_list"][0].update(open_price=90000, low_price=89995, high_price=90010)
            h.client._handle_push_kl(row)
        assert [type(event) for event in h.data] == [TradeTick, QuoteTick, Bar]
        assert h.data[0].instrument_id == h.data[1].instrument_id == MBT
        assert h.data[-1].bar_type == bar and h.data[-1].close == Price.from_str("90005.00")
    finally:
        h.loop.close()


def security(code):
    return f_varint(1, 11) + f_str(2, code)


def static(code, expiry=EXPIRY):
    basic = (
        f_bytes(1, security(code)) + f_varint(2, 123) + f_varint(3, metadata(code)["lot_size"]) + f_varint(4, 10)
        + f_str(5, code) + f_str(6, "2026-01-01")
    )
    future = f_str(1, "2026-12-24") + f_double(2, expiry) + f_varint(3, 0)
    return f_bytes(1, f_bytes(1, basic) + f_bytes(4, future))


def detail(code, expiry=EXPIRY, size=None):
    return f_bytes(1, (
        f_str(1, code) + f_bytes(2, security(code)) + f_str(3, "2026-12-24")
        + f_double(4, expiry) + f_str(6, "Bitcoin") + f_str(7, "CME") + f_str(8, "Crypto")
        + f_double(9, contract(code)["contract_size"] if size is None else size) + f_str(10, "BTC") + f_str(11, "USD")
        + f_double(12, 5.0) + f_str(13, "") + f_str(16, "ET") + f_str(17, "")
    ))


def test_cme_contract_details_over_tcp_keep_the_fractional_multiplier_and_tick():
    raw = pytest.importorskip("futu_opend_nt._rust").PyFutuClient()
    server = FakeOpenD().start()

    server.handlers[3202] = lambda _: f_varint(1, 0) + f_bytes(4, static("BTC2612") + static("MBT2612"))
    server.handlers[3218] = lambda _: f_varint(1, 0) + f_bytes(4, detail("MBT2612") + detail("BTC2612"))
    try:
        raw.connect("127.0.0.1", server.port, "cme-test", 100, request_timeout_secs=2)
        provider = FutuInstrumentProvider(raw)
        asyncio.run(provider.load_ids_async([BTC, MBT]))
        for iid, size in ((BTC, Decimal("5")), (MBT, Decimal("0.1"))):
            instrument = provider.find(iid)
            assert isinstance(instrument, FuturesContract)
            assert instrument.asset_class == AssetClass.CRYPTOCURRENCY
            assert instrument.underlying == "BTC"
            assert instrument.multiplier.as_decimal() == size
            assert instrument.price_increment.as_decimal() == Decimal(5)
            assert int(instrument.lot_size) == 1 and instrument.expiration_ns == int(EXPIRY * 1e9)
        assert [proto for proto, _ in server.received if proto != 1004] == [1001, 3202, 3218]
    finally:
        raw.disconnect()
        server.stop()


@pytest.mark.parametrize("case", ["unchanged", "multiplier", "expiry", "permission"])
def test_cme_doctor_reports_market_state_independently_of_entitlements(case, capsys):
    pytest.importorskip("futu_opend_nt._rust")
    server = FakeOpenD().start()
    code = MBT.symbol.value

    def success(body):
        return f_varint(1, 0) + f_bytes(4, body)

    def reconnected():
        return sum(p == 1001 for p, _ in server.received) == 2

    def expiry():
        return EXPIRY + (3600 if case == "expiry" and reconnected() else 0)

    def terms(_):
        if case == "permission":
            return error_response("private entitlement details")
        size = 0.2 if case == "multiplier" and reconnected() else 0.1
        return success(detail(code, expiry(), size))

    state = f_bytes(1, security(code)) + f_str(2, "private name") + f_varint(3, 25)
    snap = f_bytes(1, security(code)) + f_varint(2, 10) + f_varint(3, 0) + f_str(4, "2026-01-01") + f_varint(5, 0)
    server.handlers[1002] = lambda _: global_state_response(trade=False)
    server.handlers[3003] = lambda _: success(f_varint(2, 0) + f_varint(3, 10))
    server.handlers[3202] = lambda _: success(static(code, expiry()))
    server.handlers[3218] = terms
    server.handlers[3203] = lambda _: (
        error_response("private permission details") if case == "permission" else success(f_bytes(1, f_bytes(1, snap)))
    )
    server.handlers[3223] = lambda _: success(f_bytes(1, state))
    try:
        rc = main([
            "doctor", "--port", str(server.port), "--check-reconnect", "--instrument", str(MBT), "--market-state", "--json",
        ])
        output = capsys.readouterr()
        assert not output.err and "private" not in output.out and code not in output.out
        result = json.loads(output.out)
        assert rc == int(case != "unchanged")
        assert result["instrument"]["state_name"] == "FUTURE_BREAK_OVER"
        assert result["instrument"]["metadata"] == (case != "permission")
        if case == "permission":
            assert result["errors"] == ["future_info", "snapshot"]
        else:
            assert result["reconnected"] == (case == "unchanged")
            assert result["errors"] == ([] if case == "unchanged" else ["instrument_changed"])
        expected = [1001, 1002, 3003, 3202, 3218, 3203, 3223] * (1 if case == "permission" else 2)
        assert [p for p, _ in server.received if p != 1004] == expected
    finally:
        server.stop()
