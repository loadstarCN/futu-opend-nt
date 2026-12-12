"""Read-only startup checks against an in-process TCP gateway."""

from __future__ import annotations

import json
from unittest.mock import MagicMock, call

import nautilus_trader
import pytest

from futu_opend_nt import __version__
from futu_opend_nt.cli import _version_support, main
from futu_opend_nt.parsing.market_data import HAS_OPTION_GREEKS
from tests.integration.test_connect import main as check_connection
from tests.python.fake_opend import FakeOpenD, error_response, f_bytes, f_double, f_str, f_varint
from tests.python.fake_opend import global_state_response as _state

rust = pytest.importorskip("futu_opend_nt._rust")


def _reply(payload):
    return f_varint(1, 0) + f_bytes(4, payload)


def _account(idx, kind, *, market=2, env=0, status=0):
    account = (
        f_varint(1, env)
        + f_varint(2, 56789000 + idx)
        + f_varint(3, market)
        + f_str(5, "private-card")
        + f_str(8, "private-owner")
        + f_varint(9, status)
    )
    if kind is not None:
        account += f_varint(7, kind)
    return f_bytes(1, account)


@pytest.fixture
def gateway():
    server = FakeOpenD().start()
    server.handlers[1002] = lambda _: _state()
    server.handlers[3003] = lambda _: _reply(f_varint(2, 3) + f_varint(3, 17) + f_varint(4, 3) + f_varint(5, 0))
    server.handlers[2001] = lambda _: _reply(
        _account(1, 2)
        + _account(2, 4)
        + _account(3, 1)
        + _account(4, None)
        + _account(5, 2, market=1)
        + _account(6, 2, env=1)
        + _account(7, 2, status=1)
    )
    try:
        yield server
    finally:
        server.stop()


def _run(gateway, capsys, expected=0, *, as_json=True):
    args = ["doctor", "--port", str(gateway.port), "--timeout", "2"]
    assert main(args + ["--json"] if as_json else args) == expected
    output = capsys.readouterr()
    assert not output.err
    assert "private" not in output.out
    assert "5678900" not in output.out
    assert [p for p, _ in gateway.received if p != 1004] == [1001, 1002, 3003, 2001]
    return json.loads(output.out) if as_json else output.out


def test_read_only_gateway_checks_and_counts(gateway, capsys):
    report = _run(gateway, capsys)
    assert report["adapter"] == __version__
    assert report["nautilus_trader"] == nautilus_trader.__version__
    assert report["native_option_greeks"] == HAS_OPTION_GREEKS
    assert report["connected"] and not report["encrypted"]
    assert report["errors"] == []
    assert report["opend"] == {"version": 1090, "build": 6908, "quote_login": True, "trade_login": True}
    assert report["subscriptions"] == {"used": 3, "remaining": 17, "option_used": 3, "option_remaining": 0}
    assert report["paper_accounts"] == {"active": 5, "us": 4, "us_option_type": 2, "us_unknown_type": 1}


def _paper_gateway(gateway, market=1):
    from tests.python.test_simulated_gateway import _position, _row

    wire = []
    gateway.handlers[1002] = lambda _: _state(quote=False)
    gateway.handlers[2001] = lambda _: _reply(
        _account(1, 1, market=market, env=1) + _account(2, 2, market=market) + _account(3, 1, market=market)
        + _account(4, 1, market=market, status=1) + _account(5, 1, market=3 - market)
    )
    route = f_varint(1, 0) + f_varint(2, 56789003) + f_varint(3, market)
    funds = b"".join(f_double(i, v) for i, v in enumerate([99, 1234.56, 1234.56, 0, 5, 0, 1234], 1))
    payloads = {
        2101: f_bytes(2, funds + f_varint(8, market)),
        2201: f_bytes(2, _row(5, 1, remark="private-order")) if market == 1 else b"",
        2102: f_bytes(2, _position(99, 123.456)) if market == 1 else b"",
    }
    for endpoint, fields in payloads.items():
        def handle(body, tag=endpoint, data=fields):
            wire.append((tag, body))
            return _reply(f_bytes(1, route) + data)

        gateway.handlers[endpoint] = handle
    return wire, route


def _run_paper(gateway, capsys, market="HK", *, expected=0, as_json=True):
    args = ["doctor", "--port", str(gateway.port), "--timeout", "2", "--paper-check", market]
    assert main(args + ["--json"] if as_json else args) == expected
    output = capsys.readouterr()
    for sensitive in ("private", "5678900", "00700", "TENCENT", "1234.56", "123.456", "EX555"):
        assert sensitive not in output.out and sensitive not in output.err
    # An allowlist also prevents accidental trade subscriptions or history reads.
    assert {p for p, _ in gateway.received} <= {1001, 1002, 1004, 2001, 2101, 2102, 2201}
    return json.loads(output.out) if as_json else output.out


@pytest.mark.parametrize("market", [1, 2])
@pytest.mark.parametrize("as_json", [True, False])
def test_only_paper_snapshot_reads_twice_on_the_selected_route(gateway, capsys, market, as_json):
    sent, route = _paper_gateway(gateway, market)
    selected = "HK" if market == 1 else "US"
    report = _run_paper(gateway, capsys, selected, as_json=as_json)
    if as_json:
        assert report["errors"] == [] and report["reconnected"]
        assert "paper_accounts" not in report and "subscriptions" not in report
        assert report["paper_snapshot"] == report["paper_after_reconnect"] == {
            "market": selected, "balances": 1, "orders": int(market == 1), "positions": int(market == 1),
            "skipped_combinations": 0,
        }
    else:
        assert "Paper reconnect verified  True" in report and "Refreshed" in report
    assert [p for p, _ in gateway.received if p != 1004] == [1001, 1002, 2001, 2101, 2201, 2102] * 2
    assert [proto for proto, _ in sent] == [2101, 2201, 2102] * 2
    for idx, (proto, body) in enumerate(sent):
        assert f_bytes(1, route) in body
        refresh = f_varint({2101: 2, 2201: 4, 2102: 5}[proto], 1)
        assert (refresh in body) == (idx >= 3)


@pytest.mark.parametrize("failure,expected", [
    ("login", "trade_login"), ("real", "paper_selection"), ("multiple", "paper_selection"),
    ("unknown", "paper_selection"), ("changed", "paper_changed"), ("missing", "paper_funds"),
    ("funds", "paper_funds"), ("orders", "paper_orders"), ("positions", "paper_positions"),
])
def test_paper_probe_stops_on_ambiguous_or_failed_read(gateway, capsys, failure, expected):
    sent, route = _paper_gateway(gateway)
    if failure == "login":
        gateway.handlers[1002] = lambda _: _state(trade=False)
    elif failure == "real":
        gateway.handlers[2001] = lambda _: _reply(_account(3, 1, market=1, env=1))
    elif failure == "multiple":
        gateway.handlers[2001] = lambda _: _reply(_account(3, 1, market=1) + _account(6, 4, market=1))
    elif failure == "unknown":
        gateway.handlers[2001] = lambda _: _reply(_account(3, None, market=1))
    elif failure == "changed":
        accounts = iter([_account(3, 1, market=1), _account(7, 1, market=1)])
        gateway.handlers[2001] = lambda _: _reply(next(accounts))
    elif failure == "missing":
        gateway.handlers[2101] = lambda _: _reply(f_bytes(1, route))
    else:
        endpoint = {"funds": 2101, "orders": 2201, "positions": 2102}[failure]
        gateway.handlers[endpoint] = lambda _: error_response("private 56789003")
    result = _run_paper(gateway, capsys, expected=1)
    assert expected in result["errors"] and not result.get("reconnected")
    if failure in ("login", "real", "multiple", "unknown"):
        assert not sent
    if failure == "changed":
        assert [proto for proto, _ in sent] == [2101, 2201, 2102]
    assert sum(proto == 1001 for proto, _ in gateway.received) == (2 if failure == "changed" else 1)


@pytest.mark.parametrize("extra", [["--quotes-only"], ["--check-reconnect"], ["--instrument", "00700.HKEX"]])
def test_paper_probe_does_not_widen_a_quote_only_request(gateway, extra):
    with pytest.raises(SystemExit):
        main(["doctor", "--port", str(gateway.port), "--paper-check", "HK", *extra])
    assert not gateway.received


@pytest.mark.parametrize("as_json", [True, False])
def test_legacy_server_preserves_unknown_option_quota(gateway, capsys, as_json):
    gateway.handlers[3003] = lambda _: _reply(f_varint(2, 0) + f_varint(3, 10))
    output = _run(gateway, capsys, as_json=as_json)
    if as_json:
        assert output["subscriptions"]["option_remaining"] is None
        assert output["subscriptions"]["option_used"] is None
    else:
        assert "unknown remaining" in output
        assert "No orders submitted" in output


@pytest.mark.parametrize(("proto", "error"), [(1002, "state"), (3003, "quota"), (2001, "accounts")])
def test_diagnostic_queries_fail_independently_without_leaking_raw_errors(gateway, capsys, proto, error):
    gateway.handlers[proto] = lambda _: error_response("private details in OpenD message")
    output = _run(gateway, capsys, expected=1)
    assert output["errors"] == [error]
    assert ("opend" in output) == (proto != 1002)
    assert ("subscriptions" in output) == (proto != 3003)
    assert ("paper_accounts" in output) == (proto != 2001)


def test_login_failure_is_distinct_from_connectivity(gateway, capsys):
    gateway.handlers[1002] = lambda _: _state(False, False)
    result = _run(gateway, capsys, expected=1)
    assert result["connected"]
    assert result["errors"] == ["quote_login", "trade_login"]


@pytest.mark.parametrize("failure", ["connect", "timeout", "encryption"])
def test_disconnect_and_redaction_on_early_failure(monkeypatch, capsys, failure):
    client = MagicMock()
    client.is_encrypted.return_value = False
    if failure != "encryption":
        client.connect.side_effect = RuntimeError("private " + ("timed out" if failure == "timeout" else "invalid key"))
    monkeypatch.setattr(rust, "PyFutuClient", lambda: client)
    assert main(["doctor", "--rsa-key-path", "private-key.pem", "--json"]) == 1
    out = capsys.readouterr()
    assert "private" not in out.out + out.err
    assert json.loads(out.out)["errors"] == [failure]
    client.connect.assert_called_once_with(
        "127.0.0.1", 11111, "futu_opend_nt_doctor", 100, rsa_key_path="private-key.pem", request_timeout_secs=5
    )
    assert client.method_calls[1:] == (
        [call.is_encrypted(), call.disconnect()] if failure == "encryption" else [call.disconnect()]
    )


@pytest.mark.parametrize(
    "args",
    [
        ["--port", "0"],
        ["--port", "65536"],
        ["--timeout", "-1"],
        ["--instrument", "AAPL"],
        ["--instrument", "AAPL.INVALID"],
        ["--instrument", ".HKEX"],
        ["--market-state"],
        ["--calendar", "2026-01-01", "2026-01-05"],
        ["--instrument", "AAPL.NASDAQ", "--calendar", "2026-01-02", "2026-01-01"],
        ["--instrument", "AAPL.NASDAQ", "--calendar", "2026-02-30", "2026-03-01"],
        ["--instrument", "(1)AAPL270115C195000___((1))AAPL270115C200000.NASDAQ"],
    ],
)
def test_invalid_options_do_not_connect(args, monkeypatch):
    factory = MagicMock()
    monkeypatch.setattr(rust, "PyFutuClient", factory)
    with pytest.raises(SystemExit) as exit_info:
        main(["doctor", *args])
    assert exit_info.value.code == 2
    factory.assert_not_called()


def _instrument(code="AAPL", *, lot=1):
    sec = f_varint(1, 11) + f_str(2, code)
    basic = (
        f_bytes(1, sec)
        + f_varint(2, 123)
        + f_varint(3, lot)
        + f_varint(4, 3)
        + f_str(5, "private-company")
        + f_str(6, "1980-12-12")
    )
    snapshot = f_bytes(1, sec) + f_varint(2, 3) + f_varint(3, 1) + f_str(4, "1980-12-12") + f_varint(5, 1)
    return _reply(f_bytes(1, f_bytes(1, basic))), _reply(f_bytes(1, f_bytes(1, snapshot)))


def test_manual_connect_script_can_check_quotes_without_account_access(gateway, capsys):
    gateway.handlers[1002] = lambda _: _state(trade=False)
    static, snapshot = _instrument()
    sent = {}

    def capture(proto, body, reply):
        sent[proto] = body
        return reply

    gateway.handlers[3202] = lambda body: capture(3202, body, static)
    gateway.handlers[3203] = lambda body: capture(3203, body, snapshot)
    assert (
        check_connection(
            [
                "--quotes-only",
                "--instrument",
                "AAPL.NASDAQ",
                "--port",
                str(gateway.port),
                "--json",
            ]
        )
        == 0
    )
    output = capsys.readouterr()
    assert output.err == ""
    assert "private" not in output.out and "AAPL" not in output.out
    result = json.loads(output.out)
    assert result["errors"] == []
    assert result["instrument"] == {"metadata": True, "snapshot": True, "kind": "Equity", "suspended": True}
    assert not result["opend"]["trade_login"] and "paper_accounts" not in result
    assert [p for p, _ in gateway.received if p != 1004] == [1001, 1002, 3003, 3202, 3203]
    sec = f_varint(1, 11) + f_str(2, "AAPL")
    assert sent[3202] == f_bytes(1, f_bytes(3, sec))
    assert sent[3203] == f_bytes(1, f_bytes(1, sec))


@pytest.mark.parametrize("failed,reason", [(3202, "instrument"), (3203, "snapshot")])
@pytest.mark.parametrize("mismatch", [False, True])
def test_instrument_errors_and_unrelated_replies_are_redacted(gateway, capsys, failed, reason, mismatch):
    static, snapshot = _instrument()
    gateway.handlers[3202] = lambda _: static
    gateway.handlers[3203] = lambda _: snapshot
    failed_result = _instrument("NVDA")[failed - 3202] if mismatch else error_response("private details")
    gateway.handlers[failed] = lambda _: failed_result
    assert main(["doctor", "--instrument", "AAPL.NYSE", "--port", str(gateway.port), "--json"]) == 1
    output = capsys.readouterr()
    assert "private" not in output.out + output.err
    result = json.loads(output.out)
    assert result["errors"] == [reason]
    assert result["instrument"]["metadata"] == (failed != 3202)
    assert result["instrument"]["snapshot"] == (failed != 3203)
    assert [p for p, _ in gateway.received if p != 1004] == [1001, 1002, 3003, 3202, 3203, 2001]


@pytest.mark.parametrize("failure", [None, "market_state", "calendar"])
@pytest.mark.parametrize("as_json", [True, False])
def test_optional_market_inspection_stays_read_only_and_redacted(gateway, capsys, failure, as_json):
    static, snapshot = _instrument()
    gateway.handlers[3202] = lambda _: static
    gateway.handlers[3203] = lambda _: snapshot
    security = f_varint(1, 11) + f_str(2, "AAPL")
    info = f_bytes(1, security) + f_str(2, "private display name") + f_varint(3, 37)
    phases = _reply(f_bytes(1, info))
    days = _reply(
        f_bytes(1, f_str(1, "2026-02-16") + f_varint(3, 1))
        + f_bytes(1, f_str(1, "2026-02-17"))
        + f_bytes(1, f_str(1, "2026-02-20") + f_varint(3, 0)),
    )
    bad = error_response("private gateway failure")
    gateway.handlers[3223] = lambda _: bad if failure == "market_state" else phases
    gateway.handlers[3219] = lambda _: bad if failure == "calendar" else days
    args = [
        "doctor",
        "--port",
        str(gateway.port),
        "--quotes-only",
        "--instrument",
        "AAPL.NASDAQ",
        "--market-state",
        "--calendar",
        "2026-02-16",
        "2026-02-20",
    ]
    assert main(args + (["--json"] if as_json else [])) == int(bool(failure))
    out = capsys.readouterr()
    for value in ("private", "AAPL", "2026-02-16"):
        assert value not in out.out + out.err
    assert [p for p, _ in gateway.received if p != 1004] == [1001, 1002, 3003, 3202, 3203, 3223, 3219]
    if as_json:
        report = json.loads(out.out)
        assert report["errors"] == ([failure] if failure else [])
        info = report["instrument"]
        if failure != "market_state":
            assert info["market_state"] == 37 and info["state_name"] == "OVERNIGHT"
        if failure != "calendar":
            assert info["calendar"] == {"scheduled_days": 3, "half_days": 1, "unknown_type": 1}
    else:
        assert ("OVERNIGHT (37)" in out.out) == (failure != "market_state")
        assert ("Scheduled days 3  Half days 1  Unknown types 1" in out.out) == (failure != "calendar")


@pytest.mark.parametrize(
    "version,build,sessions,periods",
    [
        (0, 0, None, None),
        (901, 5000, False, False),
        (902, 4206, False, False),
        (902, 4207, True, False),
        (904, 5418, True, False),
        (1005, 0, True, None),
        (1005, 6507, True, False),
        (1005, 6508, True, True),
        (1006, 0, True, True),
    ],
)
def test_version_hints_use_known_builds_and_distinguish_unknowns(version, build, sessions, periods):
    hints = _version_support(version, build)
    assert hints["us_quote_sessions"] == sessions and hints["bars_10m_2h_3h_4h"] == periods


@pytest.mark.parametrize(("version", "build", "sessions", "combos"), [
    (0, 0, None, None), (904, 0, None, False), (904, 5407, False, False),
    (904, 5408, True, False), (904, 5418, True, False), (1007, 0, True, None),
    (1007, 6707, True, False), (1007, 6708, True, True), (1009, 6908, True, True),
])
def test_version_hints_distinguish_order_sessions_and_combos(version, build, sessions, combos):
    hints = _version_support(version, build)
    assert hints["us_order_sessions"] == sessions and hints["option_combo_orders"] == combos


@pytest.mark.parametrize("failure", [None, "snapshot", "instrument_changed", "quote_login"])
def test_quote_reconnect_compares_metadata_without_accounts_subscriptions_or_history(gateway, capsys, failure):
    from nautilus_trader.model.objects import QUANTITY_MAX

    def reconnected():
        # connection_count counts live sockets. Count handshakes across both sockets.
        return sum(proto == 1001 for proto, _ in gateway.received) == 2

    gateway.handlers[1002] = lambda _: _state(quote=failure != "quote_login" or not reconnected(), trade=False)
    gateway.handlers[3202] = lambda _: _instrument(
        lot=100 if failure == "instrument_changed" and reconnected() else 1,
    )[0]
    gateway.handlers[3203] = lambda _: (
        error_response("private") if failure == "snapshot" and reconnected() else _instrument()[1]
    )
    rc = main(["doctor", "--port", str(gateway.port), "--check-reconnect", "--instrument", "AAPL.NASDAQ", "--json"])
    out = capsys.readouterr()
    assert rc == int(bool(failure)) and not out.err
    assert not any(value in out.out for value in ("private", "AAPL", "paper_accounts"))
    result = json.loads(out.out)
    assert result["reconnected"] == (failure is None)
    assert result["quantity_max"] == int(QUANTITY_MAX)
    assert result["version_support"] == {
        "us_quote_sessions": True, "us_order_sessions": True, "option_combo_orders": True, "bars_10m_2h_3h_4h": True,
    }
    if failure:
        assert failure in result["errors"]
    else:
        assert not result["errors"]
    assert [p for p, _ in gateway.received if p != 1004] == [1001, 1002, 3003, 3202, 3203] * 2


def test_reconnect_does_not_repeat_a_failed_initial_probe(gateway, capsys):
    gateway.handlers[1002] = lambda _: _state(quote=False)
    assert main(["doctor", "--check-reconnect", "--port", str(gateway.port), "--json"]) == 1
    report = json.loads(capsys.readouterr().out)
    assert "reconnected" not in report and report["errors"] == ["quote_login"]
    assert [p for p, _ in gateway.received if p != 1004] == [1001, 1002, 3003]


def test_reconnect_requires_new_generation_and_retains_encryption(monkeypatch, capsys):
    for generations, encrypted, failure in (
        ([1, 1], [True, True], "reconnect"),
        ([1, 2], [True, False], "encryption"),
    ):
        client = MagicMock()
        client.connection_generation.side_effect = generations
        client.is_encrypted.side_effect = encrypted
        client.get_global_state.return_value = dict(server_ver=904, server_build_no=5418, qot_logined=True, trd_logined=False)
        client.get_sub_info.return_value = dict(total_used_quota=0, remain_quota=300)
        monkeypatch.setattr(rust, "PyFutuClient", lambda c=client: c)
        assert main(["doctor", "--check-reconnect", "--rsa-key-path", "private.pem"]) == 1
        out = capsys.readouterr()
        assert failure in out.out and "private" not in out.out + out.err
        assert "10m/2h/3h/4h bars no" in out.out and "US quote sessions yes" in out.out
        assert "Quote reconnect verified  False" in out.out
        assert client.disconnect.call_count == client.connect.call_count == 2
        client.get_global_state.assert_called_once()
        client.get_sub_info.assert_called_once()
        client.get_acc_list.assert_not_called()
