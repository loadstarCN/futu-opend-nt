"""Check quote session and adjustment settings through the native adapter."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from nautilus_trader.model.data import BarType

from futu_opend_nt.config import FutuDataClientConfig
from tests.python.fake_opend import FakeOpenD, f_bytes, f_str, f_varint, ok_empty_response
from tests.python.test_data_live import IID, Harness, kl_push
from tests.python.test_data_requests import END, START, kl

US_BAR = BarType.from_str("AAPL.NASDAQ-1-MINUTE-LAST-EXTERNAL")
US = US_BAR.instrument_id
SECURITY = f_varint(1, 11) + f_str(2, "AAPL")


@pytest.fixture
def h(request):
    harness = Harness(**getattr(request, "param", {}))
    harness.rust.connection_generation.return_value = 1
    try:
        yield harness
    finally:
        harness.loop.close()


def history(h, bar_type):
    req = SimpleNamespace(bar_type=bar_type, params={}, limit=10, id="test", start=START, end=END)
    h.rust.get_history_kl.return_value = []
    h.client._handle_bars = MagicMock()
    h.run(h.client._request_bars(req))
    assert h.client._handle_bars.call_args.args[-1] == {}
    return h.rust.get_history_kl.call_args


@pytest.mark.parametrize(("name", "number"), [("NONE", 0), ("RTH", 1), ("ETH", 2), ("ALL", 3)])
def test_us_session_survives_config_round_trip_and_stream_recovery(name, number):
    h = Harness(us_session=name, rehab_type=0)
    try:
        c = h.client
        assert FutuDataClientConfig.parse(c._config.json()).us_session == name
        opts = {"session": number} if number else {}
        h.run(c._subscribe_trade_ticks(US))
        h.run(c._subscribe_bars(US_BAR))
        first = h.rust.subscribe.call_args_list.copy()
        assert first[0].kwargs == opts
        assert first[1].kwargs == dict(opts, rehab_type=0)
        h.rust.connection_generation.return_value = 2
        h.run(c._restore_subscriptions())
        assert h.rust.subscribe.call_args_list == first * 2
        query = history(h, US_BAR)
        assert query.args[:4] == (11, "AAPL", 0, 1)
        assert query.kwargs == opts
        h.run(c._unsubscribe_trade_ticks(US))
        h.run(c._unsubscribe_bars(US_BAR))
        assert all(not req.kwargs for req in h.rust.subscribe.call_args_list[-2:])
    finally:
        h.loop.close()


@pytest.mark.parametrize("h", [{"us_session": "ALL", "rehab_type": 2}], indirect=True)
def test_session_only_applies_to_supported_us_data(h):
    c = h.client
    h.run(c._subscribe_quote_ticks(US))
    h.run(c._subscribe_trade_ticks(IID))
    assert [req.kwargs for req in h.rust.subscribe.call_args_list] == [{}, {}]
    for asset, period, expected in (
        (IID, "1-MINUTE", {}),
        (US, "10-MINUTE", {"session": 3}),
        (US, "1-HOUR", {"session": 3}),
        (US, "2-HOUR", {}),
        (US, "1-DAY", {}),
    ):
        bt = BarType.from_str(f"{asset}-{period}-LAST-EXTERNAL")
        h.run(c._subscribe_bars(bt))
        assert h.rust.subscribe.call_args.kwargs == dict(expected, rehab_type=2)
        query = history(h, bt)
        assert query.args[2] == 2
        assert query.kwargs == expected


@pytest.mark.parametrize("h", [{"rehab_type": 0}, {"rehab_type": 1}, {"rehab_type": 2}], indirect=True)
def test_other_adjustments_never_replace_or_close_a_live_bar(h):
    bt = BarType.from_str(f"{IID}-1-MINUTE-LAST-EXTERNAL")
    h.run(h.client._subscribe_bars(bt))
    selected = h.client._config.rehab_type
    for offset, price, rehab in (
        (0, 345.3, selected),
        (0, 345.9, (selected + 1) % 3),
        (60, 345.8, (selected + 2) % 3),
    ):
        h.client._handle_push_kl(dict(kl_push(START.timestamp() + offset, price), rehab_type=rehab))
    assert not h.data
    h.client._handle_push_kl(dict(kl_push(END.timestamp(), 345.6), rehab_type=selected))
    assert [str(bar.close) for bar in h.data] == ["345.300"]


@pytest.mark.parametrize(
    "invalid", [{"us_session": "OVERNIGHT"}, {"us_session": 4}, {"rehab_type": -1}, {"rehab_type": True}]
)
def test_configuration_refuses_unsupported_modes(invalid):
    with pytest.raises(ValueError):
        FutuDataClientConfig(**invalid)


@pytest.fixture
def gateway():
    client = pytest.importorskip("futu_opend_nt._rust").PyFutuClient()
    server = FakeOpenD().start()
    try:
        client.connect("127.0.0.1", server.port, "quote-sessions", 100, request_timeout_secs=2)
        yield client, server
    finally:
        client.disconnect()
        server.stop()


def test_wire_subscribe_unsubscribe_and_paginated_history(gateway):
    client, server = gateway
    subscriptions, queries = [], []
    server.handlers[3001] = lambda body: subscriptions.append(body) or ok_empty_response()
    client.subscribe([(11, "AAPL")], [11], True, rehab_type=0, session=3)
    client.subscribe([(11, "AAPL")], [11], False)
    base = f_bytes(1, SECURITY) + f_varint(2, 11)
    assert subscriptions == [
        f_bytes(1, base + f_varint(3, 1) + f_varint(4, 1) + f_varint(5, 0) + f_varint(10, 3)),
        f_bytes(1, base + f_varint(3, 0) + f_varint(4, 0)),
    ]

    def page(body):
        queries.append(body)
        key = f_bytes(3, b"next") if len(queries) == 1 else b""
        return f_varint(1, 0) + f_bytes(4, f_bytes(1, SECURITY) + kl(float(len(queries))) + key)

    server.handlers[3103] = page
    rows = client.get_history_kl(11, "AAPL", 0, 1, "2026-05-04", "2026-05-05", session=3)
    assert len(rows) == len(queries) == 2
    assert all(body.endswith(f_varint(10, 3)) for body in queries)
    assert queries[1].endswith(f_bytes(8, b"next") + f_varint(10, 3))


def test_invalid_low_level_modes_do_not_reach_opend(gateway):
    client, server = gateway
    for market, sub, session in [(1, 4, 3), (11, 11, 4), (11, 6, 2), (11, 2, 3)]:
        with pytest.raises(ValueError, match="session"):
            client.subscribe([(market, "AAPL")], [sub], True, session=session)
    with pytest.raises(ValueError, match="rehab_type"):
        client.subscribe([(11, "AAPL")], [11], True, rehab_type=9)
    for market, period, session in [(11, 1, 4), (1, 1, 1), (11, 13, 3)]:
        with pytest.raises(ValueError, match="session"):
            client.get_history_kl(market, "AAPL", 1, period, "2026-05-04", "2026-05-05", session=session)
    assert all(proto in (1001, 1004) for proto, _ in server.received)


@pytest.mark.parametrize("h", [{"us_session": "ALL"}], indirect=True)
def test_explicit_us_session_never_silently_falls_back_on_old_opend(h):
    h.rust.server_version.return_value = 901
    h.run(h.client._subscribe_trade_ticks(US))
    h.run(h.client._subscribe_bars(US_BAR))
    req = SimpleNamespace(bar_type=US_BAR, params={}, limit=1, id="test", start=START, end=END)
    h.client._handle_bars = MagicMock()
    h.run(h.client._request_bars(req))
    assert h.client._handle_bars.call_args.args[-1]["futu_error"] == "unsupported"
    h.rust.get_history_kl.assert_not_called()
    h.rust.subscribe.assert_not_called()
    h.run(h.client._subscribe_quote_ticks(US))
    h.rust.subscribe.assert_called_once_with([(11, "AAPL")], [2], True)
    h.rust.get_server_build_no.assert_not_called()
    h.rust.server_version.return_value = 902
    h.rust.get_server_build_no.return_value = 4207
    assert history(h, US_BAR).kwargs == {"session": 3}
    h.rust.get_server_build_no.assert_called_once_with(expected_generation=1)


@pytest.mark.parametrize("h", [{"us_session": "ALL"}], indirect=True)
def test_session_selection_checks_the_build_before_using_quote_quota(h):
    h.rust.server_version.return_value = 902
    h.rust.get_server_build_no.return_value = 4206
    h.run(h.client._subscribe_trade_ticks(US))
    h.run(h.client._subscribe_bars(US_BAR))
    req = SimpleNamespace(bar_type=US_BAR, params={}, limit=1, id="test", start=START, end=END)
    h.client._handle_bars = MagicMock()
    h.run(h.client._request_bars(req))
    assert h.client._handle_bars.call_args.args[-1]["futu_error"] == "unsupported"
    assert not h.client._active_streams
    h.rust.get_history_kl.assert_not_called()
    h.rust.subscribe.assert_not_called()
    h.rust.get_server_build_no.reset_mock()
    h.run(h.client._subscribe_quote_ticks(US))
    h.rust.subscribe.assert_called_once_with([(11, "AAPL")], [2], True)
    h.rust.get_server_build_no.assert_not_called()
