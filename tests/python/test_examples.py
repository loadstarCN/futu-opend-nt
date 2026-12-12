"""User-facing examples have observable, bounded gateway effects."""

import subprocess
import sys
from pathlib import Path
from unittest.mock import MagicMock, call

import pytest

from examples import live_market_data as live
from tests.python.fake_opend import FakeOpenD, error_response, f_bytes, f_str, f_varint
from tests.python.test_data_requests import kl, response


@pytest.fixture
def server():
    gateway = FakeOpenD().start()
    security = f_varint(1, 1) + f_str(2, "00700")
    basic = f_bytes(1, security) + f_varint(2, 3) + f_varint(3, 1) + f_str(4, "2004-06-16") + f_varint(5, 1)
    gateway.handlers[3203] = lambda _: f_varint(1, 0) + f_bytes(4, f_bytes(1, f_bytes(1, basic)))
    gateway.handlers[3103] = lambda _: response(kl(1.0) + kl(2.0))
    try:
        yield gateway
    finally:
        gateway.stop()


def test_node_example_is_offline_even_with_all():
    # Run in a child so creating and disposing a real TradingNode cannot
    # replace any test's event loop or initialize its global logging backend.
    root = Path(__file__).resolve().parents[2]
    result = subprocess.run(
        [sys.executable, "-W", "error::RuntimeWarning", "-c", """
from unittest.mock import patch
from examples import full_example
with patch("futu_opend_nt._rust.PyFutuClient") as client:
    assert full_example.main(["--all"]) == 0
    client.assert_called_once_with()
    client.return_value.connect.assert_not_called()
    client.return_value.place_order.assert_not_called()
    client.return_value.modify_order.assert_not_called()
"""],
        cwd=root, capture_output=True, text=True, timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert "TradingNode built offline" in result.stdout and "transmitted=False" in result.stdout


@pytest.mark.parametrize("history", [True, False])
def test_history_is_opt_in_and_snapshot_does_not_require_a_subscription(server, history, capsys):
    args = ["--port", str(server.port)]
    if history:
        args.extend(["--history", "2024-06-13", "2024-06-14"])
    assert live.main(args) == 0
    out = capsys.readouterr().out
    assert "00700.HKEX" in out and ("Daily bars  2" in out) == history
    assert [proto for proto, _ in server.received if proto != 1004] == [1001, 3203] + [3103] * history


@pytest.mark.parametrize("args", [
    ["--instrument", "00700"], ["--instrument", "XYZ.INVALID"], ["--port", "0"],
    ["--instrument", "MBT2612.NYSE"], ["--instrument", "BTCmain.CME"],
    ["--subscribe-seconds", "59"], ["--history", "2026-04-01", "2026-03-31"],
])
def test_example_validates_inputs_before_connect(server, args):
    with pytest.raises(SystemExit) as exc:
        live.main(["--port", str(server.port), *args])
    assert exc.value.code == 2 and not server.received


def test_snapshot_failure_is_redacted_and_stops_further_requests(server, capsys):
    server.handlers[3203] = lambda _: error_response("private data")
    assert live.main(["--port", str(server.port), "--subscribe-seconds", "61"]) == 1
    assert "private data" not in capsys.readouterr().err
    assert [proto for proto, _ in server.received if proto != 1004] == [1001, 3203]


@pytest.mark.parametrize("interrupt", [False, True])
def test_explicit_subscription_retires_the_channel_on_success_or_interruption(monkeypatch, interrupt):
    client = MagicMock()
    client.get_security_snapshot.return_value = [{"market": 1, "code": "00700", "cur_price": 300.2}]
    client.start_push.return_value = 12
    if interrupt:
        client.poll_push.side_effect = KeyboardInterrupt()
    else:
        client.poll_push.return_value = {"data": [{"market": 1, "code": "00700", "cur_price": 300.1}]}
    monkeypatch.setattr(live, "monotonic", iter((0, 1, 65)).__next__)
    monkeypatch.setattr(live, "PyFutuClient", lambda: client)
    assert live.main(["--subscribe-seconds", "65"]) == (130 if interrupt else 0)
    assert client.method_calls[2:] == [
        call.start_push([3005]), call.subscribe([(1, "00700")], [1], True),
        call.poll_push(12, timeout_ms=250), call.subscribe([(1, "00700")], [1], False),
        call.stop_push(12), call.disconnect(),
    ]
