"""Manually validate an active OpenD stream on one private, quote-only connection.

Requires --subscribe. Uses three subscriptions for at least 65 seconds per
phase. No orders, trading accounts, history or subscriptions on other sockets.
"""

from __future__ import annotations

import argparse
import asyncio
import json
from dataclasses import dataclass, field
from time import time_ns

from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.model.data import Bar, BarType, QuoteTick, TradeTick
from nautilus_trader.model.identifiers import TraderId
from nautilus_trader.model.instruments import Instrument

from futu_opend_nt import FutuBarUpdate
from futu_opend_nt._rust import PyFutuClient
from futu_opend_nt.cli import _instrument_id
from futu_opend_nt.config import FutuDataClientConfig
from futu_opend_nt.constants import FUTU_SUB_TYPE_KL_1MIN, FUTU_SUB_TYPE_ORDER_BOOK, FUTU_SUB_TYPE_TICKER
from futu_opend_nt.data import FutuLiveDataClient
from futu_opend_nt.markets import market_state_rows, requested_security
from futu_opend_nt.parsing.market_data import seconds_to_ns
from futu_opend_nt.providers import FutuInstrumentProvider

_STREAMS = {FUTU_SUB_TYPE_TICKER, FUTU_SUB_TYPE_ORDER_BOOK, FUTU_SUB_TYPE_KL_1MIN}
_SECOND = 1_000_000_000
_MINUTE = 60 * _SECOND
_MIN_SECONDS = 65
_MAX_GAP = 30 * _SECOND


@dataclass
class Evidence:
    """Count new activity, not a cached batch at subscription time."""

    bar_type: BarType
    started: int = field(default_factory=lambda: time_ns())
    trades: int = 0
    quotes: int = 0
    updates: int = 0
    closes: int = 0
    rollover: bool = False
    invalid: bool = False
    _last: dict = field(default_factory=dict)
    _gaps: dict = field(default_factory=dict)
    _partial: tuple | None = None
    _revised: int = 0
    _closed: int = 0

    def _advance(self, kind, timestamp, key, now):
        # Identical snapshots and late duplicates cannot keep a stream alive.
        previous, received, value = self._last.get(kind, (0, self.started, None))
        if timestamp <= previous or key == value:
            return
        self._gaps[kind] = max(self._gaps.get(kind, 0), now - received)
        self._last[kind] = timestamp, now, key

    def handle(self, item):
        now = time_ns()
        if isinstance(item, FutuBarUpdate):
            item = item.bar
        if isinstance(item, Bar):
            if item.bar_type != self.bar_type or item.ts_event < self.started - _MINUTE:
                return
            if item.ts_event > now + 2 * _SECOND:
                self.invalid = True
                return
            value = (item.ts_event, item.open, item.high, item.low, item.close, item.volume)
            if item.is_revision:
                self.updates += 1
                if now - item.ts_event <= _MINUTE:
                    # Revisions within the same minute share a bar timestamp.
                    self._advance(Bar, now, value, now)
                if self._partial and self._partial[0] == item.ts_event and self._partial != value:
                    self._revised = item.ts_event
                if self._closed and item.ts_event == self._closed + _MINUTE and self._revised == self._closed:
                    self.rollover = True
                self._partial = value
            else:
                self.invalid |= self._closed >= item.ts_event or self._partial != value
                self._closed = item.ts_event
                self.closes += 1
            return
        if not isinstance(item, (QuoteTick, TradeTick)) or item.instrument_id != self.bar_type.instrument_id:
            return
        if item.ts_event < self.started or not -2 * _SECOND <= now - item.ts_event <= _MAX_GAP:
            return
        if isinstance(item, TradeTick):
            self.trades += 1
            key = item.trade_id
        else:
            self.quotes += 1
            key = (item.bid_price, item.ask_price, item.bid_size, item.ask_size)
        self._advance(type(item), item.ts_event, key, now)

    def summary(self):
        now = time_ns()
        streams = {"trades": TradeTick, "book": QuoteTick, "bars": Bar}
        gaps = {
            name: max(self._gaps[kind], now - self._last[kind][1]) if kind in self._last else now - self.started
            for name, kind in streams.items()
        }
        active = {name: kind in self._last and gaps[name] <= _MAX_GAP for name, kind in streams.items()}
        return dict(
            trades=self.trades, quotes=self.quotes, updates=self.updates, closes=self.closes,
            continuous_trades=active["trades"], changing_book=active["book"], continuous_bars=active["bars"],
            max_gap_seconds={name: gap / _SECOND for name, gap in gaps.items()},
            revised_then_closed=self.rollover, consistent_bars=not self.invalid,
            passed=all(active.values()) and self.rollover and not self.invalid,
        )


def _owned(info, security):
    return {
        item["sub_type"]
        for conn in info["conn_sub_info_list"] if conn["is_own_conn_data"] is True
        for item in conn["sub_info_list"]
        for sec in item["security_list"] if (sec["market"], sec["code"]) == security
    }


async def _observe(seconds):
    await asyncio.sleep(seconds)


async def check(args, report):
    iid = args.instrument
    security = requested_security(iid)
    bar_type = BarType.from_str(f"{iid}-1-MINUTE-LAST-EXTERNAL")
    raw = PyFutuClient()
    cfg = FutuDataClientConfig(
        host="127.0.0.1", port=args.port, rsa_key_path=args.rsa_key_path, request_timeout=5.0,
        client_id="quote-verification", reconnect_interval=1.0, allow_synthetic_quotes=False,
        publish_bar_updates=True, rehab_type=0 if iid.venue.value == "CME" else 1,
        instrument_provider=InstrumentProviderConfig(load_ids=frozenset({iid})),
    )
    clock = LiveClock()
    bus = MessageBus(trader_id=TraderId("CHECK-001"), clock=clock)
    cache = Cache()
    sample = None

    def receive(data):
        if isinstance(data, Instrument):
            cache.add_instrument(data)
        elif sample is not None:
            sample.handle(data)

    bus.register(endpoint="DataEngine.process", handler=receive)
    bus.subscribe(topic=FutuBarUpdate.TOPIC, handler=receive)
    client = FutuLiveDataClient(
        loop=asyncio.get_running_loop(), client=raw, msgbus=bus, cache=cache, clock=clock,
        instrument_provider=FutuInstrumentProvider(raw, cfg.instrument_provider), config=cfg,
    )
    started = False
    try:
        report["stage"] = "connect_and_load"
        await client._connect()
        if cache.instrument(iid) is None:
            return
        report["stage"] = "preflight"
        phase = market_state_rows(await asyncio.to_thread(raw.get_market_state, [security]), (security,))
        report["market_state"] = state = phase[security][1]
        if state not in (3, 5, 15, 23, 25):
            return
        (snap,) = await asyncio.to_thread(raw.get_security_snapshot, [security])
        if (snap["market"], snap["code"]) != security or snap["is_suspended"] is not False:
            return
        if not 0 <= time_ns() - seconds_to_ns(snap.get("update_timestamp"), 0) <= 90 * _SECOND:
            report["stage"] = "stale_snapshot"
            return
        info = await asyncio.to_thread(raw.get_sub_info, False)
        report["quota_before"] = info["total_used_quota"]
        if info["remain_quota"] < len(_STREAMS) or _owned(info, security):
            report["stage"] = "quota"
            return
        generation = raw.connection_generation()
        report["stage"] = "subscribe"
        started = True
        # Include an immediate first bar push, even before subscribe returns.
        sample = Evidence(bar_type)
        await client._subscribe_trade_ticks(iid)
        await client._subscribe_quote_ticks(iid)
        await client._subscribe_bars(bar_type)
        for name in ("initial", "restored"):
            report["stage"] = name
            await _observe(args.seconds)
            report[name] = sample.summary()
            if raw.connection_generation() != generation or not raw.is_connected():
                report["stage"] = "unexpected_disconnect"
                return
            info = await asyncio.to_thread(raw.get_sub_info, False)
            if _owned(info, security) != _STREAMS:
                report["stage"] = "incomplete_subscriptions"
                return
            if not report[name]["passed"]:
                return
            if name == "initial":
                # Release only this socket's three subscriptions before the
                # planned cut, retaining demand inside the adapter.
                report["stage"] = "reconnect"
                await asyncio.to_thread(raw.subscribe, [security], sorted(_STREAMS), False)
                if _owned(await asyncio.to_thread(raw.get_sub_info, False), security):
                    return
                await asyncio.to_thread(raw.disconnect)
                sample = Evidence(bar_type)
                generation += 1
                async with asyncio.timeout(25):
                    while client._restored_generation != generation or not raw.is_connected():
                        await asyncio.sleep(0.05)
        report["stage"] = "complete"
    finally:
        try:
            if started and raw.is_connected():
                await client._unsubscribe_bars(bar_type)
                await client._unsubscribe_quote_ticks(iid)
                await client._unsubscribe_trade_ticks(iid)
                info = await asyncio.to_thread(raw.get_sub_info, False)
                report["quota_after"] = info["total_used_quota"]
                report["released"] = not _owned(info, security)
        finally:
            await client._disconnect()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--instrument", required=True, type=_instrument_id)
    parser.add_argument("--subscribe", required=True, action="store_true", help="Use three quote subscriptions")
    parser.add_argument("--port", type=int, default=11111)
    parser.add_argument("--rsa-key-path")
    parser.add_argument("--seconds", type=int, default=125, help="Seconds per phase, 65 to 300")
    args = parser.parse_args(argv)
    if not 1 <= args.port <= 65535 or not _MIN_SECONDS <= args.seconds <= 300:
        parser.error("Use port 1..65535 and 65..300 seconds per phase")
    report = {"stage": "start"}
    try:
        asyncio.run(check(args, report))
    except KeyboardInterrupt:
        report["stage"] = "interrupted"
    except Exception:
        report["failed_during"] = report["stage"]
        report["stage"] = "error"
    print(json.dumps(report, sort_keys=True))
    return int(report["stage"] != "complete" or not report.get("released"))


if __name__ == "__main__":
    raise SystemExit(main())
