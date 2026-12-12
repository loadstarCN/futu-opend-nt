"""Parse Futu instrument data to NautilusTrader instruments."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from decimal import Decimal
from math import isfinite
from typing import Any

from nautilus_trader.model.enums import AssetClass, OptionKind
from nautilus_trader.model.identifiers import InstrumentId, Symbol, Venue
from nautilus_trader.model.instruments import Equity, FuturesContract, OptionContract
from nautilus_trader.model.objects import PRICE_MAX, QUANTITY_MAX, Currency, Price, Quantity

from futu_opend_nt.common import futu_security_to_instrument_id, is_cme_bitcoin_future, security_ids
from futu_opend_nt.constants import (
    CME_VENUE,
    FUTU_OPTION_TYPE_CALL,
    FUTU_OPTION_TYPE_PUT,
    FUTU_QOT_MARKET_HK,
    FUTU_QOT_MARKET_HK_FUTURE,
    FUTU_QOT_MARKET_TO_CURRENCY,
    FUTU_SEC_TYPE_DRVT,
    FUTU_SEC_TYPE_ETF,
    FUTU_SEC_TYPE_FUTURE,
    FUTU_SEC_TYPE_STOCK,
    FUTU_SEC_TYPE_WARRANT,
)
from futu_opend_nt.parsing.market_data import MAX_PRECISION, infer_precision, seconds_to_ns

logger = logging.getLogger(__name__)

# Market-based minimum price precision.  Futu's `price_spread` is the tick for
# the *current* price band only (HK spreads change with price), so the finest
# tick of the market is used as the instrument precision and strategies should
# round to the live band with `hk_tick_size()` when needed.
_MARKET_PRECISION: dict[int, int] = {
    1: 3,   # HK (finest tick 0.001)
    2: 3,   # HK_FUTURE
    11: 2,  # US
    12: 2,  # US_OPTION
    21: 2,  # CN_SH
    22: 2,  # CN_SZ
    31: 3,  # SG
}
_DEFAULT_PRECISION = 3
_OPTION_METADATA = (
    "option_owner_market",
    "index_option_type",
    "expiration_cycle",
    "option_standard_type",
    "option_settlement_mode",
    "is_suspended",
)

# HKEX Second Schedule, parts A (phase 2, 2026-08-03), D and E.
# Each price is the INCLUSIVE upper bound, in the security's quotation currency.
HK_TICK_TABLE = (
    (0.25, 0.001), (10, 0.005), (20, 0.01), (50, 0.02), (100, 0.05),
    (200, 0.10), (500, 0.20), (1000, 0.50), (2000, 1.0), (5000, 2.0), (9995, 5.0),
)
_HK_TABLES = {
    "equity": HK_TICK_TABLE,
    "etp": (
        (1, 0.001), (5, 0.002), (10, 0.005), (20, 0.01), (100, 0.02),
        (200, 0.05), (500, 0.10), (1000, 0.20), (2000, 0.50), (9999, 1.0),
    ),
    "structured": (
        (0.25, 0.001), (0.5, 0.005), (10, 0.01), (20, 0.02), (100, 0.05),
        *HK_TICK_TABLE[5:],
    ),
}

# Backwards-compatible aliases (sec_type constants used to live here)
_SEC_TYPE_STOCK = FUTU_SEC_TYPE_STOCK
_SEC_TYPE_ETF = FUTU_SEC_TYPE_ETF
_SEC_TYPE_WARRANT = FUTU_SEC_TYPE_WARRANT
_SEC_TYPE_CBBC = 6  # legacy adapter value, kept for callers passing it
_SEC_TYPE_OPTION = 7  # legacy adapter value
_SEC_TYPE_FUTURE = 8  # legacy adapter value

# sec_type -> instrument family.  Both the official Qot_Common.SecurityType
# values (DRVT=8 options, FUTURE=10) and the legacy adapter values (7/8) are
# accepted; ambiguity on 8 is resolved by looking at the extended data.
_EQUITY_SEC_TYPES = frozenset({FUTU_SEC_TYPE_STOCK, FUTU_SEC_TYPE_ETF, FUTU_SEC_TYPE_WARRANT, _SEC_TYPE_CBBC, 2})


def hk_tick_size(price: float, *, table: str = "equity") -> float:
    """Current HKEX spread for ordinary shares, standard ETPs or structured products."""
    if table not in _HK_TABLES:
        raise ValueError(f"Unknown HKEX spread table: {table}")
    if isfinite(price) and price >= 0.01:
        for upper, spread in _HK_TABLES[table]:
            if price <= upper:
                return spread
    raise ValueError(f"Price outside HKEX {table} spread table: {price}")


def _precision_from_spread(spread: float | None, market: int = 0) -> tuple[int, str]:
    """Derive price precision and increment.

    The precision is the finer of the market's finest tick and the spread
    reported by OpenD; the increment is ``10**-precision``.
    """
    precision = _MARKET_PRECISION.get(market, _DEFAULT_PRECISION)
    if spread is not None and spread > 0:
        precision = max(precision, infer_precision(spread))
    precision = min(precision, 9)
    increment = f"{10 ** -precision:.{precision}f}" if precision > 0 else "1"
    return precision, increment


def _determine_currency(market: int) -> Currency:
    """Determine currency based on Futu market code."""
    return Currency.from_str(FUTU_QOT_MARKET_TO_CURRENCY.get(market, "USD"))


def _instrument_family(static_info: dict[str, Any]) -> str:
    sec_type = static_info.get("sec_type", FUTU_SEC_TYPE_STOCK)
    if "option_owner_code" in static_info or "strike_price" in static_info or sec_type in (FUTU_SEC_TYPE_DRVT, _SEC_TYPE_OPTION):
        if sec_type == FUTU_SEC_TYPE_DRVT and "last_trade_timestamp" in static_info and "strike_price" not in static_info:
            return "future"
        return "option"
    if sec_type == FUTU_SEC_TYPE_FUTURE or "last_trade_timestamp" in static_info or "is_main_contract" in static_info:
        return "future"
    if sec_type in _EQUITY_SEC_TYPES:
        return "equity"
    logger.warning("Unknown sec_type %s for %s, treating as Equity", sec_type, static_info.get("code"))
    return "equity"


def parse_futu_instrument(
    static_info: dict[str, Any],
    ts_init: int = 0,
    *,
    requested_id: InstrumentId | None = None,
) -> Equity | OptionContract | FuturesContract | None:
    """Parse Futu static info dict to NautilusTrader instrument.

    Dispatches by ``sec_type`` and the presence of option/future extended data:
    stocks/ETFs/warrants/CBBCs -> ``Equity``; options -> ``OptionContract``;
    futures -> ``FuturesContract``.
    """
    try:
        market = static_info.get("market", 0)
        code = static_info.get("code", "")
        if requested_id is not None and requested_id not in security_ids(market, code):
            return None
        instrument_id = requested_id or futu_security_to_instrument_id(market, code)
        currency = _determine_currency(market)

        family = _instrument_family(static_info)
        if instrument_id.venue == CME_VENUE and (family != "future" or static_info.get("sec_type") != FUTU_SEC_TYPE_FUTURE):
            return None
        if family == "option":
            return _parse_futu_option(static_info, instrument_id, currency, ts_init)
        if family == "future":
            return _parse_futu_future(static_info, instrument_id, currency, ts_init)
        return _parse_futu_equity(static_info, instrument_id, currency, ts_init)
    except Exception as e:
        logger.warning("Failed to parse instrument: %s", e)
        return None


def _parse_futu_equity(
    static_info: dict[str, Any],
    instrument_id: InstrumentId,
    currency: Currency,
    ts_init: int = 0,
) -> Equity:
    """Parse Futu static info to NautilusTrader Equity."""
    code = static_info.get("code", "")
    lot_size = static_info.get("lot_size", 1) or 1
    market = static_info.get("market", 0)
    spread = static_info.get("price_spread")
    precision, increment = _precision_from_spread(spread, market)

    return Equity(
        instrument_id=instrument_id,
        raw_symbol=Symbol(code),
        currency=currency,
        price_precision=precision,
        price_increment=Price.from_str(increment),
        lot_size=Quantity.from_int(int(lot_size)),
        ts_event=ts_init,
        ts_init=ts_init,
    )


def _parse_time_string_ns(value: str | None) -> int:
    """Parse ``YYYY-MM-DD`` / ``YYYY-MM-DD HH:MM:SS`` (treated as UTC) to nanoseconds."""
    if not value:
        return 0
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            dt = datetime.strptime(value, fmt).replace(tzinfo=UTC)
            return int(dt.timestamp() * 1_000_000_000)
        except ValueError:
            continue
    return 0


def _parse_futu_option(
    static_info: dict[str, Any],
    instrument_id: InstrumentId,
    currency: Currency,
    ts_init: int = 0,
) -> OptionContract:
    """Parse Futu static info to NautilusTrader OptionContract."""
    code = static_info.get("code", "")
    lot_size = static_info.get("lot_size", 1) or 1

    futu_option_type = static_info.get("option_type", FUTU_OPTION_TYPE_CALL)
    option_kind = OptionKind.CALL if futu_option_type == FUTU_OPTION_TYPE_CALL else OptionKind.PUT

    strike_price_val = static_info.get("strike_price", 0.0) or 0.0
    strike_timestamp = static_info.get("strike_timestamp", 0.0) or 0.0
    expiration_ns = int(strike_timestamp * 1e9) if strike_timestamp else _parse_time_string_ns(static_info.get("strike_time"))

    owner_code = static_info.get("option_owner_code", "") or code

    market = static_info.get("market", 0)
    spread = static_info.get("price_spread")
    precision, increment = _precision_from_spread(spread, market)
    strike_precision = max(precision, infer_precision(float(strike_price_val)))

    return OptionContract(
        instrument_id=instrument_id,
        raw_symbol=Symbol(code),
        asset_class=AssetClass.INDEX if static_info.get("index_option_type") in (1, 2) else AssetClass.EQUITY,
        currency=currency,
        price_precision=precision,
        price_increment=Price.from_str(increment),
        multiplier=Quantity.from_int(int(lot_size)),
        lot_size=Quantity.from_int(1),
        underlying=owner_code,
        option_kind=option_kind,
        strike_price=Price(round(float(strike_price_val), strike_precision), strike_precision),
        activation_ns=0,
        expiration_ns=expiration_ns,
        ts_event=ts_init,
        ts_init=ts_init,
        info={key: static_info[key] for key in _OPTION_METADATA if static_info.get(key) is not None},
    )


def with_future_details(info: dict[str, Any], details: dict[str, Any]) -> dict[str, Any]:
    """Merge a matching Qot_GetFutureInfo response without replacing the static identity."""
    if (
        not is_cme_bitcoin_future(info["market"], info["code"])
        or type(details.get("market")) is not int
        or (info["market"], info["code"]) != (details["market"], details["code"])
        or type(info.get("sec_type")) is not int or info["sec_type"] != FUTU_SEC_TYPE_FUTURE
    ):
        raise ValueError("Mismatched OpenD future details")
    if (
        info.get("is_main_contract") or details.get("origin_code") not in (None, "", info["code"])
        or details.get("origin_market") not in (None, info["market"])
    ):
        raise ValueError("Expected an individual futures contract")
    expiry = details.get("last_trade_timestamp")
    if expiry is None:
        expiry = info.get("last_trade_timestamp")
    if not seconds_to_ns(expiry, 0) or info.get("last_trade_timestamp") not in (None, expiry):
        raise ValueError("Inconsistent OpenD contract expiry")
    return {
        **info, "last_trade_timestamp": expiry,
        **{k: details[k] for k in ("exchange", "quote_currency", "contract_size", "min_var")},
    }


def _cme_terms(info: dict[str, Any]) -> tuple[Quantity, Price, int]:
    # Qot_GetStaticInfo.lotSize is integral. A micro contract can represent
    # a fraction of a bitcoin, so the contract details are mandatory.
    if str(info.get("exchange")).strip().upper() not in {
        "CME", "CME GROUP", "CHICAGO MERCANTILE EXCHANGE", "芝商所", "芝加哥商业交易所", "芝加哥商業交易所",
    } or str(info.get("quote_currency")).strip().upper() not in {"USD", "美元"}:
        raise ValueError("Expected a USD contract on CME")
    size, tick = info["contract_size"], info["min_var"]
    if any(type(v) not in (float, int) or not isfinite(v) or v <= 0 for v in (size, tick)):
        raise ValueError("Invalid OpenD contract size or tick")
    decimal_size = Decimal(str(size)).normalize()
    if size > QUANTITY_MAX or tick > PRICE_MAX or int(decimal_size.as_tuple().exponent) < -MAX_PRECISION:
        raise ValueError("OpenD contract size or tick out of range")
    multiplier = Quantity.from_str(format(decimal_size, "f"))
    increment = Price.from_str(f"{tick:.{max(2, infer_precision(tick))}f}")
    expiry = seconds_to_ns(info.get("last_trade_timestamp"), 0)
    if (
        multiplier.as_decimal() != decimal_size or increment.as_decimal() != Decimal(str(tick))
        or not expiry or info.get("is_main_contract")
    ):
        raise ValueError("Cannot represent OpenD contract terms exactly")
    return multiplier, increment, expiry


def _parse_futu_future(
    static_info: dict[str, Any],
    instrument_id: InstrumentId,
    currency: Currency,
    ts_init: int = 0,
) -> FuturesContract:
    """Parse Futu static info to NautilusTrader FuturesContract."""
    code = static_info.get("code", "")
    lot_size = static_info.get("lot_size", 1) or 1

    last_trade_timestamp = static_info.get("last_trade_timestamp", 0.0) or 0.0
    expiration_ns = int(last_trade_timestamp * 1e9) if last_trade_timestamp else _parse_time_string_ns(static_info.get("last_trade_time"))

    market = static_info.get("market", 0)
    if instrument_id.venue == CME_VENUE:
        multiplier, price_increment, expiration_ns = _cme_terms(static_info)
        asset_class, underlying = AssetClass.CRYPTOCURRENCY, "BTC"
    else:
        precision, increment = _precision_from_spread(static_info.get("price_spread"), market)
        price_increment = Price.from_str(increment)
        multiplier = Quantity.from_int(int(lot_size))
        asset_class = AssetClass.INDEX if market in (FUTU_QOT_MARKET_HK, FUTU_QOT_MARKET_HK_FUTURE) else AssetClass.COMMODITY
        underlying = static_info.get("owner_code") or code

    return FuturesContract(
        instrument_id=instrument_id,
        raw_symbol=Symbol(code),
        asset_class=asset_class,
        currency=currency,
        price_precision=price_increment.precision,
        price_increment=price_increment,
        multiplier=multiplier,
        lot_size=Quantity.from_int(1),
        underlying=underlying,
        activation_ns=0,
        expiration_ns=expiration_ns,
        ts_event=ts_init,
        ts_init=ts_init,
    )


def parse_option_chain(
    chain: list[dict[str, Any]],
    owner_market: int,
    owner_code: str,
    ts_init: int = 0,
    *,
    venue: Venue | None = None,
) -> list[OptionContract]:
    """Convert ``PyFutuClient.get_option_chain`` output into ``OptionContract`` objects.

    Each chain item has ``strike_time``/``strike_timestamp`` and an
    ``option_list`` of ``{"call": {...}, "put": {...}}`` dicts. Use the
    requested venue to disambiguate US series which share an OpenD market.
    """
    contracts: list[OptionContract] = []
    for expiry in chain:
        strike_time = expiry.get("strike_time")
        strike_timestamp = expiry.get("strike_timestamp")
        for item in expiry.get("option_list", []):
            for leg in ("call", "put"):
                info = item.get(leg)
                if not info or not info.get("code") or info.get("strike_price") is None:
                    continue
                static = dict(info)
                if not isinstance(static["code"], str) or not static["code"].strip() or not static["code"].isprintable():
                    continue
                static.setdefault("market", owner_market)
                static["strike_time"] = static.get("strike_time") or strike_time
                static["strike_timestamp"] = static.get("strike_timestamp") or strike_timestamp
                static.setdefault("option_owner_code", owner_code)
                static.setdefault("option_owner_market", owner_market)
                if (static["option_owner_market"], static["option_owner_code"]) != (owner_market, owner_code):
                    continue
                kind = FUTU_OPTION_TYPE_CALL if leg == "call" else FUTU_OPTION_TYPE_PUT
                if static.setdefault("option_type", kind) != kind:
                    continue
                static["sec_type"] = FUTU_SEC_TYPE_DRVT
                requested_id = InstrumentId(Symbol(static["code"]), venue) if venue is not None else None
                parsed = parse_futu_instrument(static, ts_init, requested_id=requested_id)
                if isinstance(parsed, OptionContract):
                    contracts.append(parsed)
    return contracts
