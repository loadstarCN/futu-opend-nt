"""Read-only OpenD market queries and local data notifications."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date, datetime
from typing import ClassVar, Literal

from nautilus_trader.core.uuid import UUID4
from nautilus_trader.model.data import Bar, BarType
from nautilus_trader.model.identifiers import ClientId, InstrumentId, Venue

from futu_opend_nt.common import instrument_id_to_futu_security
from futu_opend_nt.parsing.combo import is_spread_id

type Security = tuple[int, str]
type RequestFailureReason = Literal["query_failed", "unsupported", "volume_out_of_range"]


@dataclass(frozen=True, slots=True)
class FutuBarUpdate:
    """A provisional OpenD bar, delivered locally outside the completed-bar cache."""

    TOPIC: ClassVar[str] = "events.futu.bar_update"

    client_id: ClientId
    bar: Bar


@dataclass(frozen=True, slots=True)
class FutuDataRequestFailure:
    """One failed adapter request, published locally before its empty response.

    Nautilus may split a request into several date ranges. The correlation ID
    identifies the immediate parent, or the request itself for a direct call.
    """

    TOPIC: ClassVar[str] = "events.futu.data_request_failure"

    client_id: ClientId
    request_id: UUID4
    correlation_id: UUID4
    request_type: str
    reason: RequestFailureReason
    venue: Venue | None
    instrument_id: InstrumentId | None
    bar_type: BarType | None
    ts_init: int


# TradeDateMarket uses a different namespace from QotMarket. In particular
# the US calendar is 2, whereas a US security carries market 11.
_CALENDARS = {
    "HK": 1,
    "US": 2,
    "CN": 3,
    "NT": 4,
    "ST": 5,
    "JP_FUTURE": 6,
    "SG_FUTURE": 7,
    "SG": 8,
    "MY": 9,
    "JP": 10,
}
_DAY_TYPES = {0: "WHOLE", 1: "MORNING", 2: "AFTERNOON"}
_STATES = {
    0: "NONE",
    1: "AUCTION",
    2: "WAITING_OPEN",
    3: "MORNING",
    4: "REST",
    5: "AFTERNOON",
    6: "CLOSED",
    8: "PRE_MARKET_BEGIN",
    9: "PRE_MARKET_END",
    10: "AFTER_HOURS_BEGIN",
    11: "AFTER_HOURS_END",
    12: "FUTU_SWITCH_DATE",
    13: "NIGHT_OPEN",
    14: "NIGHT_END",
    15: "FUTURE_DAY_OPEN",
    16: "FUTURE_DAY_BREAK",
    17: "FUTURE_DAY_CLOSE",
    18: "FUTURE_DAY_WAIT_OPEN",
    19: "HK_CAS",
    20: "FUTURE_NIGHT_WAIT",
    21: "FUTURE_AFTERNOON",
    22: "FUTURE_SWITCH_DATE",
    23: "FUTURE_OPEN",
    24: "FUTURE_BREAK",
    25: "FUTURE_BREAK_OVER",
    26: "FUTURE_CLOSE",
    27: "STIB_AFTER_HOURS_WAIT",
    28: "STIB_AFTER_HOURS_BEGIN",
    29: "STIB_AFTER_HOURS_END",
    30: "CLOSE_AUCTION",
    31: "AFTERNOON_END",
    32: "NIGHT",
    33: "OVERNIGHT_BEGIN",
    34: "OVERNIGHT_END",
    35: "TRADE_AT_LAST",
    36: "TRADE_AUCTION",
    37: "OVERNIGHT",
}


@dataclass(frozen=True, slots=True)
class FutuMarketState:
    """The market phase for one requested instrument. This is not a trade permission."""

    instrument_id: InstrumentId
    name: str
    market_state: int

    @property
    def state_name(self) -> str | None:
        """Known phase name, or None for future OpenD codes."""
        return _STATES.get(self.market_state)


@dataclass(frozen=True, slots=True)
class FutuTradingDay:
    """An exchange-local trading date. The schedule omits emergency closures."""

    date: date
    trade_date_type: int | None
    timestamp: float | None

    @property
    def type_name(self) -> str | None:
        """WHOLE, MORNING, AFTERNOON or None for a missing or unknown type."""
        return _DAY_TYPES.get(self.trade_date_type) if self.trade_date_type is not None else None


def requested_security(instrument_id: InstrumentId) -> Security:
    if not isinstance(instrument_id, InstrumentId):
        raise TypeError("Expected a Nautilus InstrumentId")
    if is_spread_id(instrument_id):
        raise ValueError("Query individual legs for an option spread")
    market, code = instrument_id_to_futu_security(instrument_id)
    if not market or not code.strip():
        raise ValueError(f"Unsupported OpenD security {instrument_id}")
    return market, code


def market_state_rows(rows: list[dict], requested: tuple[Security, ...]) -> dict[Security, tuple[str, int]]:
    missing = set(requested)
    result = {}
    for row in rows:
        key = row.get("market"), row.get("code")
        if type(key[0]) is not int or not isinstance(key[1], str) or key not in missing:
            raise ValueError("Unexpected or duplicate market state security")
        state, name = row.get("market_state"), row.get("name")
        if type(state) is not int or not isinstance(name, str):
            raise ValueError("Missing or invalid OpenD market state")
        missing.remove(key)
        result[key] = name, state
    if missing:
        raise ValueError("Incomplete OpenD market state response")
    return result


def calendar_request(
    start: date,
    end: date,
    market: str | None,
    instrument_id: InstrumentId | None,
) -> tuple[int, str, str, Security | None]:
    for day in (start, end):
        if not isinstance(day, date) or isinstance(day, datetime):
            raise TypeError("Use exchange-local date values for start and end")
    if start > end:
        raise ValueError("Trading calendar start is after end")
    if (instrument_id is None) == (market is None):
        raise ValueError("Specify exactly one of market or instrument_id")
    if instrument_id is not None:
        return 0, start.isoformat(), end.isoformat(), requested_security(instrument_id)
    if not isinstance(market, str) or market not in _CALENDARS:
        raise ValueError(f"Unknown calendar market, choose from {', '.join(_CALENDARS)}")
    return _CALENDARS[market], start.isoformat(), end.isoformat(), None


def trading_days(rows: list[dict], start: date, end: date) -> list[FutuTradingDay]:
    result = {}
    for row in rows:
        label = row.get("time")
        if not isinstance(label, str):
            raise ValueError("Missing OpenD trading date")
        day = date.fromisoformat(label)
        if label != day.isoformat() or not start <= day <= end or day in result:
            raise ValueError("Invalid, out-of-range or duplicate OpenD trading date")
        kind = row.get("trade_date_type")
        if kind is not None and type(kind) is not int:
            raise ValueError("Invalid OpenD trading date type")
        stamp = row.get("timestamp")
        if stamp is not None and (type(stamp) not in (float, int) or not math.isfinite(stamp)):
            raise ValueError("Invalid OpenD trading date timestamp")
        result[day] = FutuTradingDay(day, kind, stamp)
    return [result[day] for day in sorted(result)]
