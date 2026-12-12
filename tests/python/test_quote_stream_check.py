"""Exercise the opt-in stream verification on loopback, without a real login."""

import json
from time import time
from unittest.mock import Mock

import pytest

from tests.python.fake_opend import FakeOpenD, f_bytes, f_double, f_str, f_varint, static_equity_response
from tests.python.test_adapter_gateway import _minute, _ok, _until

pytest.importorskip("futu_opend_nt._rust")
from tests.integration import check_quote_stream as probe  # noqa: E402

_SEC = f_varint(1, 1) + f_str(2, "00700")


def _ticker(ts, sequence):
    tick = (
        f_str(1, "2026-01-02 09:30:00") + f_varint(2, sequence) + f_varint(3, 1) + f_double(4, 300)
        + f_varint(5, 15) + f_double(6, 4500) + f_double(11, ts)
    )
    return 3011, _ok(f_bytes(1, _SEC) + f_bytes(2, tick))


def _book(ts, qty):
    level = f_varint(2, qty) + f_varint(3, 1)
    return 3013, _ok(
        f_bytes(1, _SEC) + f_bytes(2, f_double(1, 301) + level) + f_bytes(3, f_double(1, 299) + level)
        + f_double(5, ts) + f_double(7, ts),
    )


@pytest.mark.parametrize("options", [
    [], ["--instrument", "00700.HKEX"], ["--subscribe", "--instrument", "BTC.CME"],
    ["--subscribe", "--instrument", "00700.HKEX", "--seconds", "64"],
    ["--subscribe", "--instrument", "00700.HKEX", "--seconds", "301"],
])
def test_stream_probe_requires_explicit_consent_and_bounded_duration(options, monkeypatch):
    client = Mock()
    monkeypatch.setattr(probe, "PyFutuClient", client)
    with pytest.raises(SystemExit):
        probe.main(options)
    client.assert_not_called()


@pytest.mark.parametrize("case", [
    "closed", "delayed", "quota", "complete", "cached", "stalled", "cleanup",
    "early_burst", "frozen_book", "trade_gap", "stale_bars", "silent_start", "boundary",
])
def test_stream_probe_uses_three_quote_streams_and_no_trading_or_history(case, monkeypatch, capsys):
    server = FakeOpenD().start()
    anchor = (int(time()) // 60 + 1) * 60
    now = anchor
    phases = 0
    received = []
    handle = probe.Evidence.handle

    def track(sample, data):
        handle(sample, data)
        if isinstance(data, (probe.TradeTick, probe.QuoteTick, probe.FutuBarUpdate)):
            received.append(data)

    monkeypatch.setattr(probe.Evidence, "handle", track)
    monkeypatch.setattr(probe, "time_ns", lambda: now * 10**9)
    server.handlers[3202] = lambda _: static_equity_response(100)
    phase = f_bytes(1, _SEC) + f_str(2, "private") + f_varint(3, 6 if case == "closed" else 3)
    server.handlers[3223] = lambda _: _ok(f_bytes(1, phase))
    snapshot = (
        f_bytes(1, _SEC) + f_varint(2, 3) + f_varint(3, 0) + f_str(4, "2004-06-16") + f_varint(5, 100)
        + f_double(17, now - (900 if case == "delayed" else 1))
    )
    server.handlers[3203] = lambda _: _ok(f_bytes(1, f_bytes(1, snapshot)))

    def quota(_):
        changes = sum(proto == 3001 for proto, _ in server.received)
        active = changes in (3, 7) or (case == "cleanup" and changes == 10)
        remaining = 2 if case == "quota" else 20
        own = b""
        if active:
            own = b"".join(f_bytes(1, f_varint(1, kind) + f_bytes(2, _SEC)) for kind in (2, 4, 11))
        connection = own + f_varint(2, 3 if active else 0) + f_varint(3, 1)
        return _ok(f_bytes(1, connection) + f_varint(2, 3 if active else 0) + f_varint(3, remaining))

    async def observe(seconds):
        nonlocal now, phases
        assert seconds == 125
        phases += 1
        if case == "stalled" and phases == 2:
            return
        started = now
        book_start = {"silent_start": 40, "boundary": 30}.get(case, 0)
        for idx, offset in enumerate((2, 10, 30, 40, 60, 80, 95, 115, 123)):
            now = started + offset
            stamp = now if case != "cached" else now - 600
            batch = []
            stopped = case == "early_burst" and offset > 10
            if not stopped and not (case == "trade_gap" and offset in (40, 60)):
                batch.append(_ticker(stamp, phases * 10 + idx))
            if not stopped and offset >= book_start:
                qty = 10 + (min(idx, 1) if case == "frozen_book" else idx)
                batch.append(_book(stamp, qty))
            if not (case == "stale_bars" and phases == 2 and offset > 60):
                batch.append(_minute(now // 60 * 60, 300 + idx))
            expected = len(received) + len(batch)
            server.push_batch(batch)
            # Let the native polling task drain this batch before advancing time.
            await _until(lambda count=expected: len(received) == count)
        now = started + seconds

    server.handlers[3003] = quota
    monkeypatch.setattr(probe, "_observe", observe)
    try:
        rc = probe.main(["--instrument", "00700.HKEX", "--port", str(server.port), "--subscribe"])
        output = capsys.readouterr()
        report = json.loads(output.out)
        assert "private" not in output.out and "00700" not in output.out
        assert rc == int(case not in ("complete", "boundary")), report
        calls = [p for p, _ in server.received]
        assert set(calls) <= {1001, 1004, 3202, 3203, 3223, 3001, 3003}
        if case in ("closed", "delayed", "quota"):
            assert 3001 not in calls and not phases
            assert report["stage"] == {"closed": "preflight", "delayed": "stale_snapshot", "quota": "quota"}[case]
        elif case in ("cached", "early_burst", "frozen_book", "trade_gap", "silent_start"):
            assert phases == 1 and not report["initial"]["passed"] and report["released"]
            assert calls.count(3001) == 6
            initial = report["initial"]
            assert initial["revised_then_closed"] and initial["continuous_bars"]
            gaps = initial["max_gap_seconds"]
            if case == "early_burst":
                assert gaps["trades"] == gaps["book"] == 115
            if case == "trade_gap":
                assert not initial["continuous_trades"] and gaps["trades"] == 50
            if case in ("frozen_book", "silent_start"):
                assert not initial["changing_book"] and gaps["book"] == (115 if case == "frozen_book" else 40)
        else:
            assert phases == calls.count(1001) == 2
            assert calls.count(3001) == 10
            assert report["initial"]["passed"] and report["restored"]["passed"] == (case not in ("stalled", "stale_bars"))
            assert report["released"] == (case != "cleanup")
            if case == "stale_bars":
                assert report["restored"]["revised_then_closed"] and not report["restored"]["continuous_bars"]
                assert report["restored"]["max_gap_seconds"]["bars"] == 65
            if case == "boundary":
                assert report["restored"]["max_gap_seconds"]["book"] == 30
    finally:
        server.stop()
