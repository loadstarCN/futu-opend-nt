"""Common utilities for Futu OpenD adapter."""

from __future__ import annotations

import re

from nautilus_trader.model.identifiers import InstrumentId, Symbol

from futu_opend_nt.constants import (
    CME_VENUE,
    FUTU_MARKET_TO_VENUE,
    FUTU_NOTIFY_TYPE_CONN_STATUS,
    FUTU_NOTIFY_TYPE_GTW_EVENT,
    FUTU_NOTIFY_TYPE_PROGRAM_STATUS,
    FUTU_NOTIFY_TYPE_USED_QUOTA,
    FUTU_QOT_MARKET_US,
    FUTU_VENUE,
    NASDAQ_VENUE,
    VENUE_TO_FUTU_MARKET,
)

_CME_BITCOIN_MONTH = re.compile(r"(?:BTC|MBT)[0-9]{2}(?:0[1-9]|1[0-2])")


def is_cme_bitcoin_future(market: int, code: str) -> bool:
    """Only dated OpenD BTC/MBT contracts. BTC alone can be a US share."""
    return (
        type(market) is int and market == FUTU_QOT_MARKET_US and isinstance(code, str)
        and len(code) == 7 and _CME_BITCOIN_MONTH.fullmatch(code) is not None
    )


def is_us_future_alias(market: int, code: str) -> bool:
    """Block continuous aliases and noncanonical spellings on US equity routes."""
    return market == FUTU_QOT_MARKET_US and len(code) == 7 and (
        code.upper() in ("BTCMAIN", "MBTMAIN") or is_cme_bitcoin_future(market, code.upper())
    )


def log_futu_notify(log, data: dict) -> None:
    """Log an OpenD ``Notify`` (proto 1003) push at an appropriate level.

    ``log`` is a Nautilus component logger (``self._log``).  Shared by the data
    and execution clients so whichever one owns the connection reports gateway
    events, connection status and quota usage.
    """
    ntype = data.get("type")
    if ntype == FUTU_NOTIFY_TYPE_GTW_EVENT:
        event = data.get("event") or {}
        log.warning(f"OpenD gateway event {event.get('event_type')}: {event.get('desc')}")
    elif ntype == FUTU_NOTIFY_TYPE_CONN_STATUS:
        status = data.get("connect_status") or {}
        level = log.info if status.get("qot_logined") else log.warning
        level(
            f"OpenD connection status: qot_logined={status.get('qot_logined')} "
            f"trd_logined={status.get('trd_logined')}",
        )
    elif ntype == FUTU_NOTIFY_TYPE_PROGRAM_STATUS:
        status = data.get("program_status") or {}
        log.info(f"OpenD program status: type={status.get('type')} {status.get('desc') or ''}")
    elif ntype == FUTU_NOTIFY_TYPE_USED_QUOTA:
        quota = data.get("used_quota") or {}
        log.info(
            f"OpenD quota used: subscriptions={quota.get('used_sub_quota')} "
            f"history_kl={quota.get('used_kline_quota')}",
        )
    else:
        log.debug(f"OpenD notify: {data}")


def futu_security_to_instrument_id(market: int, code: str) -> InstrumentId:
    """Convert Futu security (market, code) to NautilusTrader InstrumentId.

    Parameters
    ----------
    market : int
        Futu QotMarket value.
    code : str
        Futu security code (e.g., "00700", "AAPL").

    Returns
    -------
    InstrumentId
    """
    if not isinstance(code, str) or not code.strip() or not code.isprintable():
        raise ValueError("Invalid OpenD security code")
    venue = CME_VENUE if is_cme_bitcoin_future(market, code) else FUTU_MARKET_TO_VENUE.get(market, FUTU_VENUE)
    return InstrumentId(Symbol(code), venue)


def security_ids(market: int, code: str) -> tuple[InstrumentId, ...]:
    """OpenD identifies US shares by code alone. Preserve the requested venue."""
    primary = futu_security_to_instrument_id(market, code)
    if market == FUTU_QOT_MARKET_US and primary.venue != CME_VENUE:
        return primary, InstrumentId(primary.symbol, NASDAQ_VENUE)
    return (primary,)


def instrument_id_to_futu_security(instrument_id: InstrumentId) -> tuple[int, str]:
    """Convert NautilusTrader InstrumentId to Futu security (market, code).

    Parameters
    ----------
    instrument_id : InstrumentId
        The NautilusTrader instrument ID.

    Returns
    -------
    tuple[int, str]
        (market, code) pair.
    """
    venue = instrument_id.venue
    market = VENUE_TO_FUTU_MARKET.get(venue, 0)
    code = instrument_id.symbol.value
    if venue == CME_VENUE:
        return (FUTU_QOT_MARKET_US if is_cme_bitcoin_future(FUTU_QOT_MARKET_US, code) else 0), code
    if is_us_future_alias(market, code):
        return 0, code
    return market, code
