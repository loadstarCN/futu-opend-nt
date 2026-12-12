"""Instrument requests must describe this query, including in a populated provider."""

import asyncio
from unittest.mock import AsyncMock, call

import pytest
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.data import messages
from nautilus_trader.data.engine import DataEngine
from nautilus_trader.model.identifiers import InstrumentId, Venue

from futu_opend_nt.providers import FutuInstrumentProvider
from tests.python.fake_opend import FakeOpenD, f_bytes, f_str, f_varint, ok_empty_response, static_equity_response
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
        server.handlers[3202] = lambda _: static_equity_response(100)
        (instrument,) = asyncio.run(provider.fetch_venue_async(IID.venue))
        assert instrument.id == IID and instrument.lot_size == 100
        assert provider.list_all() == []
    finally:
        client.disconnect()
        server.stop()


def command(h, cls, iid=None, *, venue=None):
    return cls(
        client_id=h.client.id,
        venue=iid.venue if iid else venue,
        command_id=UUID4(),
        ts_init=h.clock.timestamp_ns(),
        **({"instrument_id": iid} if iid else {}),
    )


def test_native_individual_and_venue_watches_are_scoped_and_coalesced(h):
    provider = h.client._instrument_provider
    h.rust.get_static_info.side_effect = equities
    us = InstrumentId.from_str("AAPL.NASDAQ")
    other = InstrumentId.from_str("09988.HKEX")
    h.run(provider.load_ids_async([IID, us, other]))
    h.rust.get_static_info.reset_mock()
    c = h.client
    del c._handle_data
    engine = DataEngine(msgbus=h.msgbus, cache=h.cache, clock=h.clock)
    engine.register_client(c)
    h.msgbus.subscribe(topic="data.instrument.*", handler=h.data.append)

    async def run():
        engine.execute(command(h, messages.SubscribeInstrument, IID))
        engine.execute(command(h, messages.SubscribeInstruments, venue=IID.venue))
        assert set(c.subscribed_instruments()) == {IID, other}
        await c._instrument_task
        assert {i.id for i in h.data} == {IID, other}
        assert h.cache.instrument(other) is not None and h.cache.instrument(us) is None
        h.rust.get_static_info.assert_called_once_with([(1, "00700"), (1, "09988")])
        engine.execute(command(h, messages.UnsubscribeInstruments, venue=IID.venue))
        assert c.subscribed_instruments() == [IID]
        engine.execute(command(h, messages.UnsubscribeInstrument, IID))
        assert c.subscribed_instruments() == []

    try:
        h.run(run())
    finally:
        engine.dispose()
    h.rust.stock_filter.assert_not_called()
    h.rust.subscribe.assert_not_called()


async def _subscribe(h, *ids):
    for iid in ids:
        if isinstance(iid, Venue):
            h.client.subscribe_instruments(command(h, messages.SubscribeInstruments, venue=iid))
        else:
            h.client.subscribe_instrument(command(h, messages.SubscribeInstrument, iid))
    if h.client._instrument_task is not None:
        await h.client._instrument_task


def test_bulk_unsubscribe_keeps_other_actors_single_topic(h):
    h.rust.get_static_info.side_effect = equities
    h.client._instrument_provider.add(HK)
    c = h.client
    unsub = command(h, messages.UnsubscribeInstruments, venue=IID.venue)
    h.run(_subscribe(h, IID.venue))
    single = f"data.instrument.{IID.venue}.{IID.symbol}"
    all_ids = f"data.instrument.{IID.venue}.*"
    for topic in (all_ids, single):
        h.msgbus.subscribe(topic=topic, handler=h.data.append)
    c.unsubscribe_instruments(unsub)
    assert c.subscribed_instruments() == [IID]
    h.msgbus.unsubscribe(topic=all_ids, handler=h.data.append)
    c.unsubscribe_instruments(unsub)
    assert c.subscribed_instruments() == [IID]
    h.msgbus.unsubscribe(topic=single, handler=h.data.append)
    c.unsubscribe_instrument(command(h, messages.UnsubscribeInstrument, IID))
    assert c.subscribed_instruments() == []


@pytest.mark.parametrize("failure", [[], [security("09988")], RuntimeError("offline")])
def test_new_watch_rolls_back_on_failure_and_can_be_retried(h, failure):
    c = h.client
    h.rust.get_static_info.side_effect = [failure, equities([(1, "00700")])]
    h.run(_subscribe(h, IID))
    assert not c.subscribed_instruments() and not h.data
    h.run(_subscribe(h, IID))
    assert c.subscribed_instruments() == [IID] and [i.id for i in h.data] == [IID]


def test_failed_refresh_keeps_the_watch_and_does_not_loop_or_replay_cached_data(h):
    c = h.client
    rows = equities([(1, "00700")])
    h.rust.get_static_info.side_effect = [rows, RuntimeError("offline"), rows]
    h.run(_subscribe(h, IID))
    for generation in [1, 2, 2, 3, 3]:
        h.rust.connection_generation.return_value = generation
        h.run(c._restore_subscriptions())
        assert c._restored_generation == generation
        assert c.subscribed_instruments() == [IID]
        assert h.rust.get_static_info.call_count == generation
        assert len(h.data) == (2 if generation == 3 else 1)
    c.unsubscribe_instrument(command(h, messages.UnsubscribeInstrument, IID))
    h.rust.connection_generation.return_value = 4
    h.run(c._restore_subscriptions())
    assert len(h.data) == 2 and h.rust.get_static_info.call_count == 3


@pytest.mark.parametrize("again", [False, True])
def test_unsubscribed_or_replaced_watch_discards_inflight_data(h, again):
    c = h.client
    entered, release = asyncio.Event(), asyncio.Event()
    fetch = c._instrument_provider.fetch_ids_async
    h.rust.get_static_info.side_effect = [[dict(security(), lot_size=10)], [dict(security(), lot_size=100)]]

    async def slow(*args, **kwargs):
        result = await fetch(*args, **kwargs)
        entered.set()
        await release.wait()
        return result

    c._instrument_provider.fetch_ids_async = slow

    async def run():
        c.subscribe_instrument(command(h, messages.SubscribeInstrument, IID))
        await asyncio.wait_for(entered.wait(), timeout=2)
        c.unsubscribe_instrument(command(h, messages.UnsubscribeInstrument, IID))
        if again:
            c.subscribe_instrument(command(h, messages.SubscribeInstrument, IID))
        release.set()
        await asyncio.wait_for(c._instrument_task, timeout=2)

    h.run(run())
    assert [int(i.lot_size) for i in h.data] == ([100] if again else [])
    assert c.subscribed_instruments() == ([IID] if again else [])
    assert (c._instrument_provider.find(IID) is not None) == again


def test_refresh_after_reconnect_discards_prior_session_and_deduplicates_spread_legs(h):
    c = h.client
    leg = InstrumentId.from_str(BUTTERFLY[0][0] + ".NASDAQ")
    rows = [static_info(code) for code, _ in reversed(BUTTERFLY)]

    def reconnect(_batch):
        h.rust.connection_generation.return_value = 2
        return rows

    h.rust.get_static_info.side_effect = reconnect
    h.run(_subscribe(h, spread_id(), leg))
    assert not h.data and not c._instrument_provider.list_all()
    h.rust.get_static_info.side_effect = None
    h.rust.get_static_info.return_value = rows
    h.run(c._restore_subscriptions())
    assert [i.id for i in h.data] == [iid for iid, _ in h.data[-1].legs()] + [spread_id()]
    assert len(h.data) == 4
    assert set(c.subscribed_instruments()) == {leg, spread_id()}
    assert h.rust.get_static_info.call_count == 2
    h.rust.subscribe.assert_not_called()


def test_unloaded_bulk_and_unknown_security_do_not_call_opend(h):
    c = h.client
    h.run(_subscribe(h, IID.venue, InstrumentId.from_str("ABC.UNKNOWN")))
    assert c._instrument_task is None
    assert c.subscribed_instruments() == []
    h.rust.get_static_info.assert_not_called()
    h.rust.stock_filter.assert_not_called()


def test_stopped_loop_cannot_leave_a_phantom_watch(h):
    h.client.subscribe_instrument(command(h, messages.SubscribeInstrument, IID))
    assert h.client._instrument_task is None and not h.client.subscribed_instruments()


@pytest.mark.parametrize("source", ["plate", "expirations", "chain"])
@pytest.mark.parametrize("failure", ["network", "malformed", "reconnect"])
def test_metadata_errors_are_distinct_from_empty_results(h, source, failure):
    def issue(*args, **kwargs):
        if failure == "network":
            raise RuntimeError("offline")
        if failure == "malformed":
            return None
        h.rust.connection_generation.return_value += 1
        return []

    provider = h.client._instrument_provider
    us = InstrumentId.from_str("AAPL.NASDAQ")
    method, rpc, args = {
        "plate": (provider.load_plate_async, h.rust.get_plate_security, (1, "BK1001")),
        "expirations": (provider.get_option_expirations_async, h.rust.get_option_expiration_date, (us,)),
        "chain": (provider.load_option_chain_async, h.rust.get_option_chain, (us, "2026-01-01", "2026-01-10")),
    }[source]
    rpc.return_value = []
    assert h.run(method(*args)) == []
    rpc.side_effect = issue
    with pytest.raises({"network": RuntimeError, "malformed": ValueError, "reconnect": ConnectionError}[failure]):
        h.run(method(*args))
    assert not provider.list_all()


def test_load_all_commits_markets_plates_and_options_only_after_final_response(h):
    provider = h.client._instrument_provider
    provider.add(HK)
    h.rust.stock_filter.return_value = page(security("09988"))
    h.rust.get_static_info.side_effect = equities
    h.rust.get_plate_security.return_value = equities([(1, "00005")])
    h.rust.get_option_chain.side_effect = RuntimeError("offline")
    filters = {
        "venues": ["HKEX"],
        "plates": [(1, "BK1001")],
        "option_chains": [{"instrument_id": "AAPL.NASDAQ", "begin": "2027-01-01", "end": "2027-01-30"}],
    }
    with pytest.raises(RuntimeError, match="offline"):
        h.run(provider.load_all_async(filters))
    assert provider.list_all() == [HK]
    h.rust.get_option_chain.side_effect = None
    call = static_info(BUTTERFLY[0][0])
    h.rust.get_option_chain.return_value = [{"option_list": [{"call": call}]}]
    h.run(provider.load_all_async(filters))
    assert {str(i.id) for i in provider.list_all()} == {
        "00700.HKEX",
        "09988.HKEX",
        "00005.HKEX",
        call["code"] + ".NASDAQ",
    }


@pytest.mark.parametrize("phase", ["filter_wait", "page", "static"])
def test_retired_owner_stops_instrument_pagination_on_a_still_connected_socket(h, phase):
    def retire():
        h.client._quote_owner = object()

    def first_page(*args):
        if phase == "page":
            retire()
            return page(security(), total=2, last=False)
        return page(*(security(f"{i:05d}") for i in range(101)))

    def first_static(batch):
        retire()
        return equities(batch)

    if phase == "filter_wait":
        h.client._instrument_provider._stock_filter_limit.acquire = AsyncMock(side_effect=retire)
    h.rust.stock_filter.side_effect = first_page
    h.rust.get_static_info.side_effect = first_static
    result = collect(h, "instruments", request_for(h, "instruments"))
    assert not result.data and result.params["futu_error"] == "query_failed"
    assert h.rust.stock_filter.call_count == (phase != "filter_wait")
    assert h.rust.get_static_info.call_count == (phase == "static")
    assert not h.client._instrument_provider.list_all()
