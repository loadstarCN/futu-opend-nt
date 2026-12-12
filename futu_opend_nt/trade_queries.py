"""OpenD query windows, per-account throttling and reconciliation helpers."""

from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Iterator
from datetime import UTC, datetime, time, timedelta
from weakref import WeakKeyDictionary
from zoneinfo import ZoneInfo

from futu_opend_nt.common import futu_security_to_instrument_id
from futu_opend_nt.constants import (
    FUTU_FILL_STATUS_CANCELLED,
    FUTU_FILL_STATUS_CHANGED,
    FUTU_FILL_STATUS_OK,
    FUTU_ORDER_STATUS_ACTIVE,
    FUTU_ORDER_STATUS_FILL_CANCELLED,
    FUTU_ORDER_STATUS_TIMEOUT,
    FUTU_ORDER_STATUS_UNKNOWN,
    FUTU_ORDER_STATUS_UNSUBMITTED,
    FUTU_TRD_MARKET_CN,
    FUTU_TRD_MARKET_HK,
    FUTU_TRD_MARKET_HKCC,
    FUTU_TRD_MARKET_US,
    FUTU_TRD_SEC_MARKET_TO_QOT_MARKET,
)
from futu_opend_nt.limits import CommandWindow, RequestWindow
from futu_opend_nt.parsing.market_data import event_time_ns, seconds_to_ns

_MARKET_ZONE = {
    FUTU_TRD_MARKET_HK: "Asia/Hong_Kong",
    FUTU_TRD_MARKET_US: "America/New_York",
    FUTU_TRD_MARKET_CN: "Asia/Shanghai",
    FUTU_TRD_MARKET_HKCC: "Asia/Shanghai",
}


_TRADE_LIMITS: WeakKeyDictionary[asyncio.AbstractEventLoop, TradeQueryLimit] = WeakKeyDictionary()


class TradeQueryLimit:
    """Share OpenD's independent account limits between clients in a loop."""

    CHANGES_PER_WINDOW = 20

    def __init__(self) -> None:
        self._windows: dict[tuple[int, str], RequestWindow] = defaultdict(lambda: RequestWindow(10))
        self._placements: dict[int, CommandWindow] = defaultdict(lambda: CommandWindow(15, 0.02))
        self._changes: dict[int, CommandWindow] = defaultdict(lambda: CommandWindow(TradeQueryLimit.CHANGES_PER_WINDOW, 0.04))

    @classmethod
    def for_loop(cls, loop: asyncio.AbstractEventLoop) -> TradeQueryLimit:
        return _TRADE_LIMITS.setdefault(loop, cls())

    def window(self, account: int, method: str) -> RequestWindow:
        return self._windows[account, method]

    async def acquire(self, account: int, method: str) -> None:
        await self.window(account, method).acquire()

    def command_window(self, account: int, *, change: bool) -> CommandWindow:
        # Combo and outright orders consume the same placement budget.
        group = self._changes if change else self._placements
        return group[account]


def _utc(value: datetime) -> datetime:
    return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)


def trade_history_bounds(
    start: datetime | None,
    end: datetime | None,
    now: datetime,
) -> tuple[datetime | None, datetime | None]:
    """Resolve defaults once, before querying any market or filtering its results."""
    if start is None and end is None:
        return None, None
    until = _utc(end or now)
    since = _utc(start) if start is not None else until - timedelta(days=90)
    if since > until:
        raise ValueError("Trade history start is after end")
    return since, until


def trade_history_windows(
    market: int,
    start: datetime | None,
    end: datetime | None,
    now: datetime,
) -> Iterator[tuple[str, str]]:
    """Bound the wire queries to 90 local calendar days at a time.

    Use complete local days to cover millisecond truncation and US DST folds.
    Callers apply the exact inclusive time bounds to the returned epoch timestamps.
    """
    start_utc, end_utc = trade_history_bounds(start, end, now)
    if start_utc is None or end_utc is None:
        return
    if market not in _MARKET_ZONE:
        raise ValueError(f"No market timezone for OpenD trade history on market {market}")
    tz = ZoneInfo(_MARKET_ZONE[market])
    day = start_utc.astimezone(tz).date()
    final_day = end_utc.astimezone(tz).date()
    while day <= final_day:
        last = min(day + timedelta(days=89), final_day)
        begin = datetime.combine(day, time.min)
        finish = datetime.combine(last, time.max)
        yield begin.isoformat(" ", timespec="milliseconds"), finish.isoformat(" ", timespec="milliseconds")
        day = last + timedelta(days=1)


def _revision_time(row: dict) -> int:
    updated = seconds_to_ns(row.get("update_timestamp"), 0)
    if updated:
        return updated
    market = FUTU_TRD_SEC_MARKET_TO_QOT_MARKET.get(row.get("sec_market") or 0)
    if market and row.get("code") and (row.get("update_time") or row.get("create_time")):
        iid = futu_security_to_instrument_id(market, row["code"])
        return event_time_ns(row, iid, 0, "update_") or event_time_ns(row, iid, 0, "create_")
    return seconds_to_ns(row.get("create_timestamp"), 0)


def order_progress(row: dict) -> tuple[bool, bool, float, int, bool]:
    """An explicit bust invalidates earlier fills. TimeOut is not a final result."""
    status = row.get("order_status")
    return (
        status == FUTU_ORDER_STATUS_FILL_CANCELLED,
        status not in (None, FUTU_ORDER_STATUS_UNKNOWN, FUTU_ORDER_STATUS_UNSUBMITTED, FUTU_ORDER_STATUS_TIMEOUT),
        row.get("fill_qty") or 0,
        _revision_time(row),
        status is not None and status not in FUTU_ORDER_STATUS_ACTIVE,
    )


def fill_revision(row: dict) -> tuple[int, int]:
    """Rank live and historical versions alike. A cancellation wins a tie."""
    status = row.get("status")
    if status is not None and (
        type(status) is not int
        or status
        not in (
            FUTU_FILL_STATUS_OK,
            FUTU_FILL_STATUS_CHANGED,
            FUTU_FILL_STATUS_CANCELLED,
        )
    ):
        raise ValueError("Unknown OpenD fill status")
    priority = 2 if status == FUTU_FILL_STATUS_CANCELLED else int(status == FUTU_FILL_STATUS_CHANGED)
    return _revision_time(row), priority
