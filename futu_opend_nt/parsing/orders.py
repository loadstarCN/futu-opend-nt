"""Parse Futu order types to NautilusTrader order types."""

from __future__ import annotations

import logging
import math
import re
from decimal import Decimal
from hashlib import blake2s
from typing import Any

from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.reports import (
    FillReport,
    OrderStatusReport,
    PositionStatusReport,
)
from nautilus_trader.model.enums import (
    ContingencyType,
    LiquiditySide,
    OrderSide,
    OrderStatus,
    OrderType,
    PositionSide,
    TimeInForce,
    TrailingOffsetType,
    TriggerType,
)
from nautilus_trader.model.identifiers import (
    AccountId,
    ClientOrderId,
    InstrumentId,
    TradeId,
    VenueOrderId,
)
from nautilus_trader.model.instruments import Equity, FuturesContract, Instrument, OptionContract
from nautilus_trader.model.objects import Currency, Money, Price, Quantity
from nautilus_trader.model.orders import Order

from futu_opend_nt.common import futu_security_to_instrument_id, is_us_future_alias
from futu_opend_nt.constants import (
    CME_VENUE,
    FUTU_ORDER_SESSIONS,
    FUTU_ORDER_STATUS_CANCELLED_ALL,
    FUTU_ORDER_STATUS_CANCELLED_PART,
    FUTU_ORDER_STATUS_CANCELLING_ALL,
    FUTU_ORDER_STATUS_CANCELLING_PART,
    FUTU_ORDER_STATUS_DELETED,
    FUTU_ORDER_STATUS_DISABLED,
    FUTU_ORDER_STATUS_FAILED,
    FUTU_ORDER_STATUS_FILL_CANCELLED,
    FUTU_ORDER_STATUS_FILLED_ALL,
    FUTU_ORDER_STATUS_FILLED_PART,
    FUTU_ORDER_STATUS_SUBMIT_FAILED,
    FUTU_ORDER_STATUS_SUBMITTED,
    FUTU_ORDER_STATUS_SUBMITTING,
    FUTU_ORDER_STATUS_TIMEOUT,
    FUTU_ORDER_STATUS_UNKNOWN,
    FUTU_ORDER_STATUS_UNSUBMITTED,
    FUTU_ORDER_STATUS_WAITING_SUBMIT,
    FUTU_ORDER_TYPE_ABSOLUTE_LIMIT,
    FUTU_ORDER_TYPE_AUCTION,
    FUTU_ORDER_TYPE_AUCTION_LIMIT,
    FUTU_ORDER_TYPE_LIMIT_IF_TOUCHED,
    FUTU_ORDER_TYPE_MARKET,
    FUTU_ORDER_TYPE_MARKET_IF_TOUCHED,
    FUTU_ORDER_TYPE_NORMAL,
    FUTU_ORDER_TYPE_SPECIAL_LIMIT,
    FUTU_ORDER_TYPE_SPECIAL_LIMIT_ALL,
    FUTU_ORDER_TYPE_STOP,
    FUTU_ORDER_TYPE_STOP_LIMIT,
    FUTU_ORDER_TYPE_TRAILING_STOP,
    FUTU_ORDER_TYPE_TRAILING_STOP_LIMIT,
    FUTU_ORDER_TYPE_TWAP_LIMIT,
    FUTU_ORDER_TYPE_TWAP_MARKET,
    FUTU_ORDER_TYPE_VWAP_LIMIT,
    FUTU_ORDER_TYPE_VWAP_MARKET,
    FUTU_POSITION_SIDE_LONG,
    FUTU_POSITION_SIDE_SHORT,
    FUTU_QOT_MARKET_TO_CURRENCY,
    FUTU_QOT_MARKET_US,
    FUTU_TAG_FILL_OUTSIDE_RTH,
    FUTU_TAG_ORDER_SESSION,
    FUTU_TIF_DAY,
    FUTU_TIF_GTC,
    FUTU_TRAIL_TYPE_AMOUNT,
    FUTU_TRAIL_TYPE_RATIO,
    FUTU_TRD_SEC_MARKET_TO_QOT_MARKET,
    FUTU_TRD_SIDE_BUY,
    FUTU_TRD_SIDE_BUY_BACK,
    FUTU_TRD_SIDE_SELL,
    FUTU_TRD_SIDE_SELL_SHORT,
    VENUE_TO_FUTU_MARKET,
)
from futu_opend_nt.parsing.combo import combo_candidates, is_combo_row, is_spread_id, normalize_combo
from futu_opend_nt.parsing.market_data import event_time_ns, make_price, make_qty

logger = logging.getLogger(__name__)

# Futu `remark` is capped at 64 bytes
FUTU_REMARK_MAX_BYTES = 64


# ---------------------------------------------------------------------------
# Side / type / status / TIF mappings
# ---------------------------------------------------------------------------


def nautilus_order_side_to_futu(side: OrderSide) -> int:
    """Convert NautilusTrader OrderSide to Futu TrdSide."""
    if side == OrderSide.BUY:
        return FUTU_TRD_SIDE_BUY
    elif side == OrderSide.SELL:
        return FUTU_TRD_SIDE_SELL
    else:
        raise ValueError(f"Unsupported order side: {side}")


def futu_trd_side_to_nautilus(trd_side: int) -> OrderSide:
    """Convert Futu TrdSide to NautilusTrader OrderSide."""
    if trd_side in (FUTU_TRD_SIDE_BUY, FUTU_TRD_SIDE_BUY_BACK):
        return OrderSide.BUY
    elif trd_side in (FUTU_TRD_SIDE_SELL, FUTU_TRD_SIDE_SELL_SHORT):
        return OrderSide.SELL
    else:
        raise ValueError(f"Unsupported Futu trade side: {trd_side}")


_NAUTILUS_TO_FUTU_ORDER_TYPE: dict[OrderType, int] = {
    OrderType.LIMIT: FUTU_ORDER_TYPE_NORMAL,
    OrderType.MARKET: FUTU_ORDER_TYPE_MARKET,
    OrderType.STOP_MARKET: FUTU_ORDER_TYPE_STOP,
    OrderType.STOP_LIMIT: FUTU_ORDER_TYPE_STOP_LIMIT,
    OrderType.MARKET_IF_TOUCHED: FUTU_ORDER_TYPE_MARKET_IF_TOUCHED,
    OrderType.LIMIT_IF_TOUCHED: FUTU_ORDER_TYPE_LIMIT_IF_TOUCHED,
    OrderType.TRAILING_STOP_MARKET: FUTU_ORDER_TYPE_TRAILING_STOP,
    OrderType.TRAILING_STOP_LIMIT: FUTU_ORDER_TYPE_TRAILING_STOP_LIMIT,
}

_FUTU_TO_NAUTILUS_ORDER_TYPE: dict[int, OrderType] = {
    FUTU_ORDER_TYPE_NORMAL: OrderType.LIMIT,
    FUTU_ORDER_TYPE_ABSOLUTE_LIMIT: OrderType.LIMIT,
    FUTU_ORDER_TYPE_AUCTION_LIMIT: OrderType.LIMIT,
    FUTU_ORDER_TYPE_SPECIAL_LIMIT: OrderType.LIMIT,
    FUTU_ORDER_TYPE_SPECIAL_LIMIT_ALL: OrderType.LIMIT,
    FUTU_ORDER_TYPE_TWAP_LIMIT: OrderType.LIMIT,
    FUTU_ORDER_TYPE_VWAP_LIMIT: OrderType.LIMIT,
    FUTU_ORDER_TYPE_MARKET: OrderType.MARKET,
    FUTU_ORDER_TYPE_AUCTION: OrderType.MARKET,
    FUTU_ORDER_TYPE_TWAP_MARKET: OrderType.MARKET,
    FUTU_ORDER_TYPE_VWAP_MARKET: OrderType.MARKET,
    FUTU_ORDER_TYPE_STOP: OrderType.STOP_MARKET,
    FUTU_ORDER_TYPE_STOP_LIMIT: OrderType.STOP_LIMIT,
    FUTU_ORDER_TYPE_MARKET_IF_TOUCHED: OrderType.MARKET_IF_TOUCHED,
    FUTU_ORDER_TYPE_LIMIT_IF_TOUCHED: OrderType.LIMIT_IF_TOUCHED,
    FUTU_ORDER_TYPE_TRAILING_STOP: OrderType.TRAILING_STOP_MARKET,
    FUTU_ORDER_TYPE_TRAILING_STOP_LIMIT: OrderType.TRAILING_STOP_LIMIT,
}

# Futu order types whose trigger price lives in `aux_price`
_FUTU_TRIGGERED_ORDER_TYPES: frozenset[int] = frozenset(
    {
        FUTU_ORDER_TYPE_STOP,
        FUTU_ORDER_TYPE_STOP_LIMIT,
        FUTU_ORDER_TYPE_MARKET_IF_TOUCHED,
        FUTU_ORDER_TYPE_LIMIT_IF_TOUCHED,
    }
)


def nautilus_order_type_to_futu(order_type: OrderType) -> int:
    """Convert NautilusTrader OrderType to Futu OrderType."""
    try:
        return _NAUTILUS_TO_FUTU_ORDER_TYPE[order_type]
    except KeyError:
        raise ValueError(f"Unsupported order type: {order_type}") from None


def futu_order_type_to_nautilus(order_type: int) -> OrderType:
    """Convert Futu OrderType to NautilusTrader OrderType."""
    nt_type = _FUTU_TO_NAUTILUS_ORDER_TYPE.get(order_type)
    if nt_type is None:
        logger.warning("Unknown Futu order type %d, defaulting to LIMIT", order_type)
        return OrderType.LIMIT
    return nt_type


def futu_order_status_to_nautilus(status: int) -> OrderStatus:
    """Convert Futu OrderStatus to NautilusTrader OrderStatus."""
    if status in (FUTU_ORDER_STATUS_UNSUBMITTED, FUTU_ORDER_STATUS_UNKNOWN):
        return OrderStatus.INITIALIZED
    elif status in (FUTU_ORDER_STATUS_WAITING_SUBMIT, FUTU_ORDER_STATUS_SUBMITTING, FUTU_ORDER_STATUS_TIMEOUT):
        return OrderStatus.SUBMITTED
    elif status == FUTU_ORDER_STATUS_SUBMIT_FAILED:
        return OrderStatus.REJECTED
    elif status == FUTU_ORDER_STATUS_SUBMITTED:
        return OrderStatus.ACCEPTED
    elif status == FUTU_ORDER_STATUS_FILLED_PART:
        return OrderStatus.PARTIALLY_FILLED
    elif status == FUTU_ORDER_STATUS_FILLED_ALL:
        return OrderStatus.FILLED
    elif status in (FUTU_ORDER_STATUS_CANCELLING_PART, FUTU_ORDER_STATUS_CANCELLING_ALL):
        return OrderStatus.PENDING_CANCEL
    elif status in (
        FUTU_ORDER_STATUS_CANCELLED_PART,
        FUTU_ORDER_STATUS_CANCELLED_ALL,
        FUTU_ORDER_STATUS_DISABLED,
        FUTU_ORDER_STATUS_DELETED,
        FUTU_ORDER_STATUS_FILL_CANCELLED,
    ):
        return OrderStatus.CANCELED
    elif status == FUTU_ORDER_STATUS_FAILED:
        return OrderStatus.REJECTED
    else:
        logger.warning("Unknown Futu order status %d, defaulting to INITIALIZED", status)
        return OrderStatus.INITIALIZED


def futu_time_in_force_to_nautilus(tif: int | None) -> TimeInForce:
    """Convert Futu TimeInForce to NautilusTrader TimeInForce."""
    if tif is None:
        return TimeInForce.DAY
    elif tif == FUTU_TIF_GTC:
        return TimeInForce.GTC
    else:
        return TimeInForce.DAY


def nautilus_time_in_force_to_futu(tif: TimeInForce) -> int:
    """Convert NautilusTrader TimeInForce to Futu TimeInForce (DAY/GTC only)."""
    if tif == TimeInForce.GTC:
        return FUTU_TIF_GTC
    if tif == TimeInForce.DAY:
        return FUTU_TIF_DAY
    raise ValueError(f"Futu only supports DAY and GTC time-in-force, was {tif}")


# ---------------------------------------------------------------------------
# Client order id <-> remark
# ---------------------------------------------------------------------------


def client_order_id_to_remark(client_order_id: ClientOrderId) -> str:
    """Encode a client order ID in Futu's 64-byte ``remark`` field."""
    value = client_order_id.value
    if len(value.encode("utf-8")) > FUTU_REMARK_MAX_BYTES:
        logger.warning("client_order_id %s exceeds 64 bytes; remark truncated", value)
        value = value.encode("utf-8")[:FUTU_REMARK_MAX_BYTES].decode("utf-8", "ignore")
    return value


def client_order_id_from_remark(remark: str | None) -> ClientOrderId | None:
    """Recover a client order ID from a Futu ``remark`` (``None`` if empty/invalid)."""
    # Arbitrary human remarks need not satisfy Nautilus' native, ASCII-only
    # ClientOrderId constructor. Check before crossing the C ABI.
    if (
        not isinstance(remark, str) or not remark or not remark.isascii() or not remark.isprintable()
        or " " in remark or len(remark) > 64
    ):
        return None
    try:
        return ClientOrderId(remark)
    except Exception:
        return None


# ---------------------------------------------------------------------------
# Order -> Futu place_order parameters
# ---------------------------------------------------------------------------


def _order_hours(tags: list[str] | None) -> tuple[bool | None, int | None]:
    """Keep session choice local to one order. Never infer it from market data."""
    outside = None
    session = None
    for tag in tags or []:
        if not isinstance(tag, str):
            raise ValueError("Expected string order tags")
        if not re.match(r"^\s*(FUTU_RTH|FUTU_SESSION)\b", tag, flags=re.IGNORECASE):
            continue
        name, _, value = tag.partition(":")
        if name == FUTU_TAG_FILL_OUTSIDE_RTH:
            value = value.strip().lower()
            if value not in ("1", "true", "yes", "0", "false", "no"):
                raise ValueError("Expected FUTU_RTH:0 or FUTU_RTH:1")
            enabled = value in ("1", "true", "yes")
            if outside is not None and outside != enabled:
                raise ValueError("Conflicting FUTU_RTH tags")
            outside = enabled
        elif name == FUTU_TAG_ORDER_SESSION:
            selected = FUTU_ORDER_SESSIONS.get(value)
            if selected is None:
                raise ValueError("Expected FUTU_SESSION:RTH, ETH, ALL or OVERNIGHT")
            if session is not None and session != selected:
                raise ValueError("Conflicting FUTU_SESSION tags")
            session = selected
        else:
            raise ValueError("Malformed FUTU_RTH or FUTU_SESSION order tag")
    return outside, session


def _validate_order_constraints(order: Order) -> None:
    """Avoid silently changing the order's units, execution rules or trigger source."""
    if order.contingency_type != ContingencyType.NO_CONTINGENCY or order.linked_order_ids or order.parent_order_id:
        raise ValueError("Cannot transmit linked orders independently")
    if order.is_post_only:
        raise ValueError("Futu does not support post-only orders")
    if order.is_reduce_only:
        raise ValueError("The adapter cannot enforce reduce-only on OpenD")
    if order.is_quote_quantity:
        raise ValueError("OpenD expects units or contracts, cannot submit quote quantity")
    if getattr(order, "display_qty", None) is not None:
        raise ValueError("The adapter cannot transmit a display quantity")
    if order.emulation_trigger != TriggerType.NO_TRIGGER and order.status != OrderStatus.RELEASED:
        raise ValueError("A locally emulated order must be released before submission")
    if getattr(order, "trigger_instrument_id", None) not in (None, order.instrument_id):
        raise ValueError("The adapter cannot transmit a different trigger instrument")
    if getattr(order, "trigger_type", None) not in (None, TriggerType.DEFAULT, TriggerType.LAST_PRICE):
        raise ValueError("The adapter cannot transmit the requested trigger source")


def _wire_number(value: Decimal, name: str, places: int | None) -> float:
    """An OpenD double must preserve the decimal value without broker rounding."""
    if not value.is_finite():
        raise ValueError(f"Invalid {name}")
    if places is not None:
        _, digits, exponent = value.as_tuple()
        if isinstance(exponent, int) and exponent < -places and any(digits[exponent + places:]):
            raise ValueError(f"OpenD {name} requires at most {places} decimal places")
    result = float(value)
    if not math.isfinite(result) or Decimal(str(result)) != value:
        raise ValueError(f"OpenD cannot represent the requested {name} without rounding")
    return result


def wire_order_values(
    instrument_id: InstrumentId,
    instrument: Instrument | None,
    quantity: Quantity,
    price: Price | None,
    trigger: Price | None,
    *,
    modifying: bool = False,
) -> tuple[float, float | None, float | None]:
    """Validate outgoing constraints independently of inbound fill precision."""
    if (
        isinstance(instrument, FuturesContract) or instrument_id.venue == CME_VENUE
        or is_us_future_alias(VENUE_TO_FUTU_MARKET.get(instrument_id.venue, 0), instrument_id.symbol.value)
    ):
        raise ValueError("Futures cannot be routed through a securities account")
    if quantity <= 0:
        raise ValueError("Order quantity must be positive")
    qty = _wire_number(quantity.as_decimal(), "order quantity", 0)
    combo = is_spread_id(instrument_id)
    us = VENUE_TO_FUTU_MARKET.get(instrument_id.venue) == FUTU_QOT_MARKET_US

    def convert(value: Price | None, name: str) -> float | None:
        if value is None:
            return None
        amount = value.as_decimal()
        if combo:
            return _wire_number(amount, name, None)
        if amount <= 0:
            raise ValueError(f"Order {name} must be positive")
        # OpenD documents a stricter three-place cap on securities amendments.
        places = 3
        if us:
            places = 2 if isinstance(instrument, OptionContract) or amount >= 1 else (3 if modifying else 4)
        return _wire_number(amount, name, places)

    return qty, convert(price, "price"), convert(trigger, "trigger price")


def build_futu_order_params(
    order: Order,
    default_fill_outside_rth: bool = False,
    *,
    instrument: Instrument | None = None,
) -> dict[str, Any]:
    """Translate a Nautilus order into ``PyFutuClient.place_order`` keyword arguments.

    Raises ``ValueError`` for combinations Futu cannot express (IOC/FOK, post-only,
    unsupported order types), so the caller can reject the order up front.
    """
    _validate_order_constraints(order)

    order_type = nautilus_order_type_to_futu(order.order_type)
    us = VENUE_TO_FUTU_MARKET.get(order.instrument_id.venue) == FUTU_QOT_MARKET_US
    if not us and order.order_type == OrderType.MARKET and order.time_in_force == TimeInForce.GTC:
        raise ValueError("Hong Kong and A-share market orders require DAY")
    qty, price, trigger = wire_order_values(
        order.instrument_id, instrument, order.quantity,
        order.price if order.has_price and order.order_type != OrderType.TRAILING_STOP_LIMIT else None,
        order.trigger_price if order.has_trigger_price and order.order_type in (
            OrderType.STOP_MARKET, OrderType.STOP_LIMIT, OrderType.MARKET_IF_TOUCHED, OrderType.LIMIT_IF_TOUCHED,
        ) else None,
    )
    params: dict[str, Any] = {
        "trd_side": nautilus_order_side_to_futu(order.side),
        "order_type": order_type,
        "qty": qty,
        "price": price,
        "aux_price": trigger,
        "trail_type": None,
        "trail_value": None,
        "trail_spread": None,
        "time_in_force": nautilus_time_in_force_to_futu(order.time_in_force),
        "remark": client_order_id_to_remark(order.client_order_id),
    }

    if order.order_type in (OrderType.TRAILING_STOP_MARKET, OrderType.TRAILING_STOP_LIMIT):
        offset_type = order.trailing_offset_type
        offset = order.trailing_offset
        if offset is None or not offset.is_finite() or offset <= 0:
            raise ValueError("Trailing stop orders require a positive trailing offset")
        if offset_type == TrailingOffsetType.PRICE:
            params["trail_type"] = FUTU_TRAIL_TYPE_AMOUNT
            places = (2 if isinstance(instrument, OptionContract) else 4) if us else 3
            params["trail_value"] = _wire_number(offset, "trailing amount", places)
        elif offset_type == TrailingOffsetType.BASIS_POINTS:
            params["trail_type"] = FUTU_TRAIL_TYPE_RATIO
            _wire_number(offset, "trailing basis points", 0)
            params["trail_value"] = _wire_number(offset.scaleb(-2), "trailing percentage", 2)
        else:
            raise ValueError(f"Unsupported trailing offset type for Futu: {offset_type}")
        if order.order_type == OrderType.TRAILING_STOP_LIMIT:
            limit_offset = getattr(order, "limit_offset", None)
            if limit_offset is None or not limit_offset.is_finite() or limit_offset < 0:
                raise ValueError("Trailing stop limit orders require a nonnegative limit offset")
            params["trail_spread"] = _wire_number(limit_offset, "trailing spread", 3)

    # `fillOutsideRTH` only applies to US orders; OpenD may reject it elsewhere,
    # so it is omitted (None) for every other market.
    tag_rth, session = _order_hours(order.tags)
    if session is not None:
        if tag_rth is not None or default_fill_outside_rth:
            raise ValueError("FUTU_SESSION cannot be combined with FUTU_RTH or fill_outside_rth=True")
        if not us or not isinstance(instrument, Equity) or instrument.id != order.instrument_id:
            raise ValueError("FUTU_SESSION requires a loaded US equity")
        if order.order_type != OrderType.LIMIT:
            raise ValueError("FUTU_SESSION requires a US limit order")
        if session == FUTU_ORDER_SESSIONS["OVERNIGHT"] and order.time_in_force != TimeInForce.DAY:
            raise ValueError("FUTU_SESSION:OVERNIGHT requires DAY")
        params["session"] = session
        params["fill_outside_rth"] = None
    elif us:
        fill_outside_rth = default_fill_outside_rth if tag_rth is None else tag_rth
        if fill_outside_rth and order.order_type == OrderType.MARKET:
            raise ValueError("US market orders cannot request extended hours")
        params["fill_outside_rth"] = bool(fill_outside_rth)
    else:
        if tag_rth:
            raise ValueError("The FUTU_RTH:1 override is supported only for US orders")
        params["fill_outside_rth"] = None

    return params


# ---------------------------------------------------------------------------
# Reports
# ---------------------------------------------------------------------------


def _trigger_fields(order: dict[str, Any], instrument: Instrument | None) -> dict[str, Any]:
    """Trigger / trailing fields for a status report."""
    fields: dict[str, Any] = {}
    futu_type = order.get("order_type")
    aux = order.get("aux_price")
    if futu_type in _FUTU_TRIGGERED_ORDER_TYPES and aux:
        fields["trigger_price"] = make_price(aux, instrument)
        fields["trigger_type"] = TriggerType.LAST_PRICE
    if futu_type in (FUTU_ORDER_TYPE_TRAILING_STOP, FUTU_ORDER_TYPE_TRAILING_STOP_LIMIT):
        trail_type = order.get("trail_type")
        trail_value = order.get("trail_value")
        if trail_value is not None:
            if not math.isfinite(trail_value) or trail_value <= 0:
                raise ValueError("Invalid OpenD trailing offset")
            if trail_type == FUTU_TRAIL_TYPE_RATIO:
                fields["trailing_offset"] = Decimal(str(trail_value)) * 100
                fields["trailing_offset_type"] = TrailingOffsetType.BASIS_POINTS
            elif trail_type == FUTU_TRAIL_TYPE_AMOUNT:
                fields["trailing_offset"] = Decimal(str(trail_value))
                fields["trailing_offset_type"] = TrailingOffsetType.PRICE
            else:
                raise ValueError("Unknown OpenD trailing offset type")
        spread = order.get("trail_spread")
        if spread is not None:
            if not math.isfinite(spread) or spread < 0:
                raise ValueError("Invalid OpenD trailing spread")
            fields["limit_offset"] = Decimal(str(spread))
    return fields


def venue_id_value(key: int | str | None) -> str | None:
    """Reject placeholders and IDs that cannot round-trip through modify/cancel."""
    if type(key) is int:
        return str(key) if 0 < key < 2**64 else None
    if not isinstance(key, str) or not key or key == "0" or not key.isascii() or not key.isprintable() or " " in key:
        return None
    return key


def order_row_id(row: dict) -> str | None:
    """OpenD's combo response has only orderIDEx."""
    return venue_id_value(row.get("order_id_ex") if is_combo_row(row) else row.get("order_id"))


def fill_ids(row: dict) -> tuple[str | None, str | None]:
    """Resolve the order and trade IDs identically for pushes and reports."""
    return (
        venue_id_value(row.get("order_id")) or venue_id_value(row.get("order_id_ex")),
        venue_id_value(row.get("fill_id")) or venue_id_value(row.get("fill_id_ex")),
    )


def fill_trade_id(value: str) -> TradeId:
    """Use one stable encoding for push, revision and snapshot trade IDs."""
    # Nautilus' fixed-size ID allows 36 characters. Extended broker IDs and
    # the combination of order ID and cumulative quantity can exceed it.
    if len(value) > 36:
        value = "FT-" + blake2s(value.encode("ascii"), digest_size=16).hexdigest()
    return TradeId(value)


def consistent_order_totals(status: int, qty: float | None, filled: float | None) -> bool:
    """OpenD omits fillQty on some messages. A fill status needs a confirmed total."""
    if qty is None or type(qty) not in (int, float) or not math.isfinite(qty) or qty <= 0:
        return False
    if status == FUTU_ORDER_STATUS_FILL_CANCELLED:
        return True  # a busted order invalidates its old total
    if filled is None:
        filled = 0
    if type(filled) not in (int, float) or not 0 <= filled <= qty:
        return False
    if status == FUTU_ORDER_STATUS_FILLED_ALL:
        return filled == qty
    if status in (FUTU_ORDER_STATUS_FILLED_PART, FUTU_ORDER_STATUS_CANCELLED_PART, FUTU_ORDER_STATUS_CANCELLING_PART):
        return 0 < filled < qty
    if status in (FUTU_ORDER_STATUS_CANCELLED_ALL, FUTU_ORDER_STATUS_DELETED,
                  FUTU_ORDER_STATUS_FAILED, FUTU_ORDER_STATUS_SUBMIT_FAILED):
        return filled == 0
    return True


def parse_futu_order_to_report(
    order: dict[str, Any],
    account_id: AccountId,
    instrument: Instrument | None = None,
    ts_init: int | None = None,
    *,
    instrument_id: InstrumentId | None = None,
) -> OrderStatusReport:
    """Parse a Futu order dict to NautilusTrader OrderStatusReport.

    Parameters
    ----------
    order : dict
        Order dictionary from PyFutuClient.get_order_list().
    account_id : AccountId
        The account ID.
    instrument : Instrument, optional
        Used for price/quantity precision when available.
    ts_init : int, optional
        Report init timestamp (defaults to the order's last update time).

    Returns
    -------
    OrderStatusReport
    """
    venue_id = order_row_id(order)
    if venue_id is None:
        raise ValueError("Missing venue order ID")
    instrument_id = instrument_id or (instrument.id if instrument is not None else None)
    combo = is_combo_row(order)
    if combo:
        side = combo_candidates(order).get(instrument_id) if instrument_id is not None else None
        if side is None:
            raise ValueError("Combination report requires a matching spread ID")
        order = normalize_combo(order, side)
    elif instrument_id is None:
        instrument_id = futu_security_to_instrument_id(sec_market_to_qot_market(order.get("sec_market")), order["code"])

    if order["order_type"] not in _FUTU_TO_NAUTILUS_ORDER_TYPE:
        raise ValueError("Unknown OpenD order type in snapshot")
    if order.get("time_in_force") not in (None, FUTU_TIF_DAY, FUTU_TIF_GTC):
        raise ValueError("Unknown OpenD time in force in snapshot")
    order_side = futu_trd_side_to_nautilus(order["trd_side"])
    order_type = futu_order_type_to_nautilus(order["order_type"])
    order_status = futu_order_status_to_nautilus(order["order_status"])
    time_in_force = futu_time_in_force_to_nautilus(order.get("time_in_force"))

    qty = make_qty(order["qty"], instrument)
    busted = order["order_status"] == FUTU_ORDER_STATUS_FILL_CANCELLED
    filled_qty = make_qty(0 if busted else order.get("fill_qty"), instrument)
    status = order["order_status"]
    if order_status == OrderStatus.INITIALIZED and status != FUTU_ORDER_STATUS_UNSUBMITTED:
        raise ValueError("Unknown OpenD order status in snapshot")
    if not consistent_order_totals(status, order["qty"], order.get("fill_qty")):
        raise ValueError("Inconsistent OpenD order and fill quantities")
    limit = order.get("price")
    # Nautilus can infer a missing execution from this report. Never let an
    # order's limit or last price stand in for an unknown execution price.
    avg = order.get("fill_avg_price") if filled_qty > 0 else None
    if filled_qty > 0 and (
        avg is None or type(avg) not in (int, float) or not math.isfinite(avg) or (not combo and avg <= 0)
    ):
        raise ValueError("Missing or invalid OpenD average execution price")
    price = make_price(limit, instrument) if limit or (combo and limit is not None) else None
    avg_px = Decimal(str(avg)) if avg is not None else None

    ts_accepted = event_time_ns(order, instrument_id, 0, "create_")
    ts_last = event_time_ns(order, instrument_id, ts_accepted, "update_")
    if ts_init is None:
        ts_init = ts_last

    cancel_reason = None
    if order_status in (OrderStatus.CANCELED, OrderStatus.REJECTED):
        cancel_reason = order.get("last_err_msg") or None

    return OrderStatusReport(
        account_id=account_id,
        instrument_id=instrument_id,
        client_order_id=client_order_id_from_remark(order.get("remark")),
        venue_order_id=VenueOrderId(venue_id),
        order_side=order_side,
        order_type=order_type,
        time_in_force=time_in_force,
        order_status=order_status,
        quantity=qty,
        filled_qty=filled_qty,
        price=price,
        avg_px=avg_px,
        cancel_reason=cancel_reason,
        report_id=UUID4(),
        ts_accepted=ts_accepted,
        ts_last=ts_last,
        ts_init=ts_init,
        **_trigger_fields(order, instrument),
    )


def parse_futu_fill_to_report(
    fill: dict[str, Any],
    account_id: AccountId,
    instrument: Instrument | None = None,
    client_order_id: ClientOrderId | None = None,
    ts_init: int | None = None,
    *,
    instrument_id: InstrumentId | None = None,
) -> FillReport:
    """Parse a Futu order fill dict to NautilusTrader FillReport."""
    code = fill["code"]
    sec_market = fill.get("sec_market")
    market = sec_market_to_qot_market(sec_market)
    instrument_id = instrument_id or (instrument.id if instrument is not None else futu_security_to_instrument_id(market, code))

    order_side = futu_trd_side_to_nautilus(fill["trd_side"])

    ts_event = event_time_ns(fill, instrument_id, 0, "create_")
    if ts_init is None:
        ts_init = ts_event

    # Futu fills carry no commission; fees are only available per order via
    # `get_order_fee`, so commission is reported as zero here.
    currency = instrument.quote_currency if instrument is not None else qot_market_to_currency(market)
    commission = Money(0, currency)
    order_id, fill_id = fill_ids(fill)
    if order_id is None or fill_id is None:
        raise ValueError("Missing OpenD order or fill ID")
    last_qty = make_qty(fill["qty"], instrument)
    last_px = make_price(fill["price"], instrument)
    if last_qty <= 0 or last_px <= 0:
        raise ValueError("Invalid OpenD fill quantity or price")

    return FillReport(
        account_id=account_id,
        instrument_id=instrument_id,
        client_order_id=client_order_id,
        venue_order_id=VenueOrderId(order_id),
        trade_id=fill_trade_id(fill_id),
        order_side=order_side,
        last_qty=last_qty,
        last_px=last_px,
        commission=commission,
        liquidity_side=LiquiditySide.NO_LIQUIDITY_SIDE,
        report_id=UUID4(),
        ts_event=ts_event,
        ts_init=ts_init,
    )


def parse_futu_position_to_report(
    position: dict[str, Any],
    account_id: AccountId,
    instrument: Instrument | None = None,
    ts_init: int = 0,
    *,
    instrument_id: InstrumentId | None = None,
) -> PositionStatusReport:
    """Parse a Futu position dict to NautilusTrader PositionStatusReport."""
    code = position["code"]
    sec_market = position.get("sec_market")
    market = sec_market_to_qot_market(sec_market)
    instrument_id = instrument_id or (instrument.id if instrument is not None else futu_security_to_instrument_id(market, code))

    qty = position["qty"]
    position_side_int = position.get("position_side", FUTU_POSITION_SIDE_LONG)
    if type(qty) not in (int, float) or not math.isfinite(qty):
        raise ValueError("Invalid OpenD position quantity")
    if qty == 0:
        position_side = PositionSide.FLAT
    elif type(position_side_int) is not int or position_side_int not in (FUTU_POSITION_SIDE_LONG, FUTU_POSITION_SIDE_SHORT):
        raise ValueError("Unknown OpenD position side")
    elif position_side_int == FUTU_POSITION_SIDE_SHORT or qty < 0:
        position_side = PositionSide.SHORT
    else:
        position_side = PositionSide.LONG

    # Diluted cost can reflect realized P&L. It is not an opening average.
    cost = position.get("average_cost_price")
    if cost is None:
        cost = position.get("cost_price")
    avg_px_open = Decimal(str(cost)) if cost is not None else None
    if avg_px_open is not None and not avg_px_open.is_finite():
        raise ValueError("Invalid OpenD average cost")

    return PositionStatusReport(
        account_id=account_id,
        instrument_id=instrument_id,
        position_side=position_side,
        quantity=make_qty(abs(qty), instrument),
        avg_px_open=avg_px_open,
        report_id=UUID4(),
        ts_last=ts_init,
        ts_init=ts_init,
    )


def sec_market_to_qot_market(sec_market: int | None) -> int:
    """Map Futu TrdSecMarket to QotMarket for instrument_id resolution."""
    if sec_market is None:
        return 0
    result = FUTU_TRD_SEC_MARKET_TO_QOT_MARKET.get(sec_market)
    if result is None:
        logger.warning("Unknown sec_market=%d, defaulting to 0", sec_market)
        return 0
    return result


def qot_market_to_currency(market: int) -> Currency:
    """Map QotMarket to default currency for commission."""
    code = FUTU_QOT_MARKET_TO_CURRENCY.get(market)
    if code is None:
        logger.warning("Unknown QotMarket=%d, defaulting to USD", market)
        code = "USD"
    return Currency.from_str(code)
