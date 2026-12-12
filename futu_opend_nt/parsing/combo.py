"""Convert Nautilus option spreads to OpenD legs and back."""

from __future__ import annotations

from math import isfinite

from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.identifiers import (
    InstrumentId,
    Symbol,
    generic_spread_id_to_list,
    is_generic_spread_id,
    new_generic_spread_id,
)
from nautilus_trader.model.instruments import OptionContract, OptionSpread
from nautilus_trader.model.objects import Price, Quantity

from futu_opend_nt.constants import (
    FUTU_QOT_MARKET_US,
    FUTU_TRD_MARKET_US,
    FUTU_TRD_SEC_MARKET_US,
    FUTU_TRD_SIDE_BUY,
    FUTU_TRD_SIDE_SELL,
    NASDAQ_VENUE,
    NYSE_VENUE,
)


def is_spread_id(iid: InstrumentId) -> bool:
    """Also catch malformed one-leg IDs before they reach the single-order API."""
    return is_generic_spread_id(iid) or iid.symbol.value.startswith("(")


def spread_legs(iid: InstrumentId) -> list[tuple[InstrumentId, int]]:
    """Decode a canonical, single-venue spread. Ratios apply per spread unit."""
    if iid.venue not in (NYSE_VENUE, NASDAQ_VENUE):
        raise ValueError("Option spreads require a US venue")
    try:
        legs = generic_spread_id_to_list(iid)
    except (ValueError, OverflowError) as exc:
        raise ValueError(f"Invalid generic spread ID: {iid}") from exc
    if not 2 <= len(legs) <= 4:
        raise ValueError("Option spreads require 2 to 4 legs")
    if len({leg for leg, _ in legs}) != len(legs):
        raise ValueError("Duplicate option spread leg")
    if any(not 0 < abs(ratio) <= 0xFFFFFFFF for _, ratio in legs):
        raise ValueError("Each spread ratio must be a nonzero integer")
    if new_generic_spread_id(legs) != iid:
        raise ValueError("Use new_generic_spread_id to construct the spread ID")
    return legs


def validate_contracts(iid: InstrumentId, contracts: list[OptionContract]) -> None:
    """Require actual option definitions even for manually constructed spreads."""
    if any(not isinstance(c, OptionContract) for c in contracts):
        raise ValueError("All legs must be loaded option contracts")
    legs = spread_legs(iid)
    if len(contracts) != len(legs) or {c.id for c in contracts} != {leg for leg, _ in legs}:
        raise ValueError("Missing option contracts for spread")
    first = contracts[0]
    if any(
        c.underlying != first.underlying
        or c.multiplier != first.multiplier
        or c.quote_currency.code != "USD"
        or c.asset_class != first.asset_class
        for c in contracts
    ):
        raise ValueError("Spread legs must share a US underlying, currency and multiplier")


def make_option_spread(iid: InstrumentId, contracts: list[OptionContract]) -> OptionSpread:
    """Build a spread definition only after OpenD identified every constituent."""
    validate_contracts(iid, contracts)
    first = contracts[0]
    precision = max(c.price_precision for c in contracts)
    return OptionSpread(
        instrument_id=iid,
        raw_symbol=iid.symbol,
        asset_class=first.asset_class,
        currency=first.quote_currency,
        price_precision=precision,
        price_increment=Price(10**-precision, precision),
        multiplier=first.multiplier,
        lot_size=Quantity.from_int(1),
        underlying=first.underlying,
        strategy_type="CUSTOM",
        activation_ns=max(c.activation_ns for c in contracts),
        expiration_ns=min(c.expiration_ns for c in contracts),
        ts_event=max(c.ts_event for c in contracts),
        ts_init=max(c.ts_init for c in contracts),
    )


def combo_legs(iid: InstrumentId, side: OrderSide) -> list[tuple[int, str, int, int]]:
    """OpenD has no parent side. Selling the spread reverses every leg."""
    if side not in (OrderSide.BUY, OrderSide.SELL):
        raise ValueError("A spread requires a buy or sell side")
    return [
        (
            FUTU_QOT_MARKET_US,
            leg.symbol.value,
            FUTU_TRD_SIDE_BUY if (ratio > 0) == (side == OrderSide.BUY) else FUTU_TRD_SIDE_SELL,
            abs(ratio),
        )
        for leg, ratio in spread_legs(iid)
    ]


def net_price(price: float, side: OrderSide) -> float:
    """Translate between the instrument's price and the net price of the directed legs."""
    if not isfinite(price):
        raise ValueError("Invalid combo price")
    return -price if side == OrderSide.SELL else price


def is_combo_row(row: dict) -> bool:
    # SingleOption (1) can also appear on individual option orders.
    return bool(row.get("combo_legs")) or row.get("strategy_type") not in (None, 0, 1)


def combo_ratios(row: dict) -> dict[str, int]:
    """Validate an OpenD snapshot before using it for matching or deduplication."""
    legs = row.get("combo_legs") or []
    qty = row.get("qty")
    filled = row.get("fill_qty") or 0
    if (
        not isinstance(legs, list)
        or not 2 <= len(legs) <= 4
        or row.get("sec_market") not in (None, 0, FUTU_TRD_SEC_MARKET_US)
        or row.get("trd_market") not in (None, 0, FUTU_TRD_MARKET_US)
        or not isinstance(qty, (int, float))
        or not 0 < qty <= 2**53 - 1
        or int(qty) != qty
        or not isinstance(filled, (int, float))
        or not 0 <= filled <= qty
        or int(filled) != filled
        or (filled and row.get("fill_avg_price") is None)
    ):
        return {}
    for key in ("price", "fill_avg_price", "create_timestamp", "update_timestamp"):
        value = row.get(key)
        if value is not None and (not isinstance(value, (int, float)) or not isfinite(value)):
            return {}
    ratios: dict[str, int] = {}
    for leg in legs:
        if not isinstance(leg, dict):
            return {}
        code, ratio, side = leg.get("code"), leg.get("qty_ratio"), leg.get("trd_side")
        if (
            leg.get("market") != FUTU_QOT_MARKET_US
            or not isinstance(code, str)
            or not code
            or not code.isprintable()
            or any(c.isspace() for c in code)
            or code in ratios
            or "___" in code
            or side not in (FUTU_TRD_SIDE_BUY, FUTU_TRD_SIDE_SELL)
            or not isinstance(ratio, (float, int))
            or not 0 < ratio <= 0xFFFFFFFF
            or int(ratio) != ratio
            or qty * ratio > 2**53 - 1
        ):
            return {}
        ratios[code] = int(ratio) if side == FUTU_TRD_SIDE_BUY else -int(ratio)
    return ratios


def combo_candidates(row: dict) -> dict[InstrumentId, OrderSide]:
    """Match actual leg directions, regardless of wire order or the broker's strategy code."""
    ratios = combo_ratios(row)
    if not ratios:
        return {}
    return {
        new_generic_spread_id(
            [(InstrumentId(Symbol(code), venue), sign * ratio) for code, ratio in ratios.items()]
        ): side
        for venue in (NYSE_VENUE, NASDAQ_VENUE)
        for sign, side in ((1, OrderSide.BUY), (-1, OrderSide.SELL))
    }


def normalize_combo(row: dict, side: OrderSide) -> dict:
    """Copy a matched row into the original spread's price and side convention."""
    result = dict(row, trd_side=FUTU_TRD_SIDE_BUY if side == OrderSide.BUY else FUTU_TRD_SIDE_SELL)
    for key in ("price", "fill_avg_price"):
        if row.get(key) is not None:
            result[key] = net_price(row[key], side)
    return result
