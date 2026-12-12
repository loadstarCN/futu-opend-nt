"""Instrument requests must describe this query, including in a populated provider."""

import asyncio
from unittest.mock import AsyncMock, call

import pytest
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.data import messages
from nautilus_trader.data.engine import DataEngine
from nautilus_trader.model.identifiers import InstrumentId, Venue

from futu_opend_nt.providers import FutuInstrumentProvider
from tests.python.fake_opend import FakeOpenD, f_bytes, f_str, f_varint, ok_empty_response
from tests.python.test_combo import BUTTERFLY, spread_id, static_info
from tests.python.test_data_live import HK, IID, Harness
from tests.python.test_data_requests import collect, request_for, send_request


@pytest.fixture
def h():
    harness = Harness()
    harness.rust.connection_generation.return_value = 1
    harness.rust.is_connected.return_value = True
    try:
        yield harness
    finally:
        harness.loop.close()


def security(code="00700", market=1):
    return dict(code=code, market=market)


def page(*items, total=None, last=True):
    return dict(last_page=last, all_count=len(items) if total is None else total, data=list(items))


def equities(batch):
    return [dict(market=market, code=code, sec_type=3, lot_size=100) for market, code in reversed(batch)]


def test_existing_venue_cache_never_leaks_into_a_fresh_request(h):
    provider = h.client._instrument_provider
    provider.add(HK)
    h.rust.stock_filter.side_effect = [page(), page(security("09988")), RuntimeError("offline")]
    h.rust.get_static_info.side_effect = equities
    engine = DataEngine(msgbus=h.msgbus, cache=h.cache, clock=h.clock)
    engine.register_client(h.client)
    h.msgbus.subscribe(topic="data.instrument.*", handler=h.data.append)
    try:
        empty = h.run(send_request(h, "instruments", 0))
        assert "futu_error" not in empty.params and h.data == []
        # Both engine versions cache/publish definitions and clear the callback data.
        fresh = h.run(send_request(h, "instruments", 0))
        assert "futu_error" not in fresh.params
        assert h.cache.instrument(InstrumentId.from_str("09988.HKEX")) is not None
        failed = h.run(send_request(h, "instruments", 0))
        assert failed.params["futu_error"] == "query_failed"
        assert [str(i.id) for i in h.data] == ["09988.HKEX"]
        assert engine.response_count == 3
        assert {str(i.id) for i in provider.list_all()} == {"00700.HKEX", "09988.HKEX"}
    finally:
        engine.dispose()


@pytest.mark.parametrize("venue", ["SSE", "SZSE", "both"])
def test_both_mainland_exchanges_use_one_cursor_and_keep_their_own_venues(h, venue):
    h.rust.stock_filter.side_effect = [
        page(security("000001", 22), total=3, last=False),
        page(security("600000", 21), security("000002", 22), total=3),
    ]
    h.rust.get_static_info.side_effect = equities
    provider = h.client._instrument_provider
    provider._stock_filter_limit.acquire = AsyncMock()
    if venue == "both":
        h.run(provider.load_all_async({"markets": [21, 22], "venues": ["SZSE", "SSE"]}))
        loaded = provider.list_all()
    else:
        loaded = h.run(provider.fetch_venue_async(Venue(venue)))
        assert provider.list_all() == []
    first = 22 if venue == "SZSE" else 21
    assert h.rust.stock_filter.call_args_list == [call(first, 0, 200), call(first, 1, 200)]
    assert provider._stock_filter_limit.acquire.await_count == 2
    ids = ["000001.SZSE", "600000.SSE", "000002.SZSE"]
    assert [str(i.id) for i in loaded] == [i for i in ids if venue == "both" or i.endswith(venue)]


def test_market_aliases_share_filter_pages_and_static_information(h):
    h.rust.stock_filter.return_value = page(security("AAPL", 11))
    h.rust.get_static_info.side_effect = equities
    provider = h.client._instrument_provider
    h.run(provider.load_all_async({"venues": ["NASDAQ", "NYSE", "NASDAQ"]}))
    h.rust.stock_filter.assert_called_once_with(11, 0, 200)
    h.rust.get_static_info.assert_called_once_with([(11, "AAPL")])
    assert {str(i.id) for i in provider.list_all()} == {"AAPL.NASDAQ", "AAPL.NYSE"}


@pytest.mark.parametrize(
    "bad",
    [
        None,
        {},
        {"data": [], "all_count": 0},
        {"last_page": True, "all_count": 0},
        page(total=True),
        page(total=-1),
        page(last=1),
        page(last=False, total=2),
        page(security("00001"), last=False, total=1),
        page(security("00001"), total=2),
        page(security("00001"), total=0),
        page(security(), security()),
        page(security("", 1)),
        page(security("AAPL", 11)),
        page(security("00700", True)),
        page(*(security(str(i)) for i in range(201))),
    ],
)
def test_bad_page_completes_query_without_fetching_or_caching_a_partial_list(h, bad):
    h.rust.stock_filter.side_effect = [bad, AssertionError("unexpected second page")]
    result = collect(h, "instruments", request_for(h, "instruments"))
    assert result.data == [] and result.params["futu_error"] == "query_failed"
    h.rust.stock_filter.assert_called_once()
    h.rust.get_static_info.assert_not_called()
    assert not h.client._instrument_provider.list_all()


@pytest.mark.parametrize(
    "second",
    [page(security(), total=2), page(security("09988"), total=3), RuntimeError("offline")],
)
def test_repeated_page_changing_count_or_error_stops_immediately(h, second):
    h.rust.stock_filter.side_effect = [page(security(), total=2, last=False), second]
    result = collect(h, "instruments", request_for(h, "instruments"))
    assert result.data == [] and result.params["futu_error"] == "query_failed"
    assert h.rust.stock_filter.call_count == 2
    h.rust.get_static_info.assert_not_called()


@pytest.mark.parametrize("last", [[], [security("09988")], [security("00100")] * 2, RuntimeError("offline")])
def test_failure_in_final_static_batch_does_not_commit_prior_batches(h, last):
    h.rust.stock_filter.return_value = page(*(security(f"{i:05d}") for i in range(101)))
    h.rust.get_static_info.side_effect = [equities([(1, f"{i:05d}") for i in range(100)]), last]
    result = collect(h, "instruments", request_for(h, "instruments"))
    assert result.data == [] and result.params["futu_error"] == "query_failed"
    assert [len(c.args[0]) for c in h.rust.get_static_info.call_args_list] == [100, 1]
    assert h.client._instrument_provider.list_all() == []


@pytest.mark.parametrize("point", ["limit", "filter", "static"])
def test_reconnect_never_splices_a_market_listing_across_sessions(h, point):
    def disconnect(result):
        h.rust.connection_generation.return_value = 2
        return result

    provider = h.client._instrument_provider
    if point == "limit":
        provider._stock_filter_limit.acquire = AsyncMock(side_effect=lambda: disconnect(None))
    h.rust.stock_filter.side_effect = lambda *_: disconnect(page(security())) if point == "filter" else page(security())
    h.rust.get_static_info.side_effect = lambda batch: disconnect(equities(batch))
    result = collect(h, "instruments", request_for(h, "instruments"))
    assert result.data == [] and result.params["futu_error"] == "query_failed"
    assert provider.list_all() == []
    assert h.rust.stock_filter.call_count == (point != "limit")
    assert h.rust.get_static_info.call_count == (point == "static")


@pytest.mark.parametrize("missing", ["leg", "empty", "network"])
def test_fresh_spread_cannot_reuse_cached_legs(h, missing):
    provider = h.client._instrument_provider
    legs = [static_info(code) for code, _ in BUTTERFLY]
    h.rust.get_static_info.return_value = legs
    h.run(provider.load_async(spread_id()))
    previous = provider.find(spread_id())
    assert previous is not None
    h.rust.get_static_info.side_effect = [{"leg": legs[:-1], "empty": [], "network": RuntimeError("offline")}[missing]]
    req = messages.RequestInstrument(
        instrument_id=spread_id(),
        venue=spread_id().venue,
        client_id=h.client.id,
        start=None,
        end=None,
        callback=None,
        request_id=UUID4(),
        ts_init=h.clock.timestamp_ns(),
        params={},
    )
    result = collect(h, "instrument", req)
    assert result.data == [] and h.data == []
    assert ("futu_error" in result.params) == (missing != "empty")
    assert provider.find(spread_id()) is previous


def test_missing_payload_and_empty_result_are_distinct_across_actual_extension():
    client = pytest.importorskip("futu_opend_nt._rust").PyFutuClient()
    server = FakeOpenD().start()
    try:
        client.connect("127.0.0.1", server.port, "instrument-test", 100, request_timeout_secs=2)
        provider = FutuInstrumentProvider(client)
        server.handlers[3215] = lambda _: f_varint(1, 0)
        with pytest.raises(RuntimeError, match="missing stock filter"):
            asyncio.run(provider.fetch_venue_async(IID.venue))
        server.handlers[3202] = lambda _: f_varint(1, 0)
        with pytest.raises(RuntimeError, match="missing static information"):
            asyncio.run(provider.load_async(IID))
        server.handlers[3202] = lambda _: ok_empty_response()
        assert asyncio.run(provider.fetch_ids_async([IID])) == []
        sec = f_varint(1, 1) + f_str(2, "00700")
        stock = f_bytes(1, sec) + f_str(2, "Name")
        data = f_varint(1, 1) + f_varint(2, 1) + f_bytes(3, stock)
        server.handlers[3215] = lambda _: f_varint(1, 0) + f_bytes(4, data)
        basic = (
            f_bytes(1, sec)
            + f_varint(2, 123)
            + f_varint(3, 100)
            + f_varint(4, 3)
            + f_str(5, "Name")
            + f_str(6, "2004-06-16")
        )
        server.handlers[3202] = lambda _: f_varint(1, 0) + f_bytes(4, f_bytes(1, f_bytes(1, basic)))
        (instrument,) = asyncio.run(provider.fetch_venue_async(IID.venue))
        assert instrument.id == IID and instrument.lot_size == 100
        assert provider.list_all() == []
    finally:
        client.disconnect()
        server.stop()
