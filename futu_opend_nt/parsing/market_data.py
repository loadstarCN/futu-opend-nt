"""Parse Futu market data to NautilusTrader data types."""

from __future__ import annotations

import math
from datetime import datetime
from decimal import Decimal
from typing import Any, TypeGuard
from zoneinfo import ZoneInfo

from nautilus_trader.core.data import Data
from nautilus_trader.model import data as nt_data
from nautilus_trader.model.data import (
    Bar,
    BarSpecification,
    BarType,
    BookOrder,
    InstrumentStatus,
    OrderBookDelta,
    OrderBookDeltas,
    OrderBookDepth10,
    QuoteTick,
    TradeTick,
)
from nautilus_trader.model.enums import (
    AggressorSide,
    BarAggregation,
    BookAction,
    MarketStatusAction,
    OrderSide,
    PriceType,
    RecordFlag,
)
from nautilus_trader.model.identifiers import InstrumentId, TradeId
from nautilus_trader.model.instruments import Instrument
from nautilus_trader.model.objects import QUANTITY_MAX, Price, Quantity

from futu_opend_nt.common import instrument_id_to_futu_security
from futu_opend_nt.constants import (
    FUTU_KL_TYPE_1MIN,
    FUTU_KL_TYPE_3MIN,
    FUTU_KL_TYPE_5MIN,
    FUTU_KL_TYPE_10MIN,
    FUTU_KL_TYPE_15MIN,
    FUTU_KL_TYPE_30MIN,
    FUTU_KL_TYPE_60MIN,
    FUTU_KL_TYPE_120MIN,
    FUTU_KL_TYPE_180MIN,
    FUTU_KL_TYPE_240MIN,
    FUTU_KL_TYPE_DAY,
    FUTU_KL_TYPE_MONTH,
    FUTU_KL_TYPE_QUARTER,
    FUTU_KL_TYPE_TO_SUB_TYPE,
    FUTU_KL_TYPE_WEEK,
    FUTU_KL_TYPE_YEAR,
    FUTU_QOT_MARKET_TO_TZ,
    FUTU_SUB_TYPE_TO_KL_TYPE,
    FUTU_TICKER_DIR_ASK,
    FUTU_TICKER_DIR_BID,
)

# NautilusTrader's maximum fixed-point precision (standard precision build).
MAX_PRECISION = 9

# The native event and subscription API are optional on older Nautilus builds.
_OPTION_GREEKS = getattr(nt_data, "OptionGreeks", None)
HAS_OPTION_GREEKS = _OPTION_GREEKS is not None

# Qot_Common.SecurityStatus. Only explicit terminal conditions retire a series
# member, never a temporary suspension or the end of a trading session.
_TERMINAL_STATUSES = {
    10: "Called",
    11: "Past last trading date",
    12: "Expired",
    13: "Delisted",
}

def _finite_number(value: Any) -> TypeGuard[int | float]:
    return type(value) in (float, int) and math.isfinite(value)


def _nonnegative_number(value: Any) -> float | None:
    if _finite_number(value) and value >= 0:
        return float(value)
    return None


def parse_futu_option_greeks(data: dict, instrument_id: InstrumentId, ts_init: int) -> Data | None:
    """Convert a BasicQot or snapshot to native Greeks when all five are present.

    OpenD timestamps the last price, not its option statistics. Use receipt
    time and keep the broker's Greeks unchanged. IV is in percentage points.
    """
    if _OPTION_GREEKS is None:
        return None
    values = [data.get(key) for key in ("option_delta", "option_gamma", "option_vega", "option_theta", "option_rho")]
    if not all(map(_finite_number, values)):
        return None
    iv = _nonnegative_number(data.get("option_implied_volatility"))
    return _OPTION_GREEKS(
        instrument_id,
        *values,
        mark_iv=iv / 100 if iv is not None else None,
        bid_iv=None,
        ask_iv=None,
        underlying_price=None,
        open_interest=_nonnegative_number(data.get("option_open_interest")),
        ts_event=ts_init,
        ts_init=ts_init,
    )


def parse_futu_instrument_status(
    data: dict,
    instrument_id: InstrumentId,
    ts_init: int,
    previous: MarketStatusAction | None = None,
) -> InstrumentStatus | None:
    """Publish explicit changes to tradability without guessing session hours."""
    status = data.get("sec_status")
    if status in _TERMINAL_STATUSES:
        action = MarketStatusAction.NOT_AVAILABLE_FOR_TRADING
        reason = _TERMINAL_STATUSES[status]
    elif status == 9 or data.get("is_suspended") is True:
        action = MarketStatusAction.SUSPEND
        reason = "Suspended"
    elif status == 1 and previous == MarketStatusAction.SUSPEND:
        action = MarketStatusAction.NONE
        reason = "Suspension lifted"
    else:
        return None
    if action == previous:
        return None
    return InstrumentStatus(
        instrument_id=instrument_id,
        action=action,
        ts_event=ts_init,
        ts_init=ts_init,
        reason=reason,
        is_trading=None if action == MarketStatusAction.NONE else False,
    )


# ---------------------------------------------------------------------------
# Numeric helpers
# ---------------------------------------------------------------------------


def infer_precision(value: float, max_precision: int = MAX_PRECISION) -> int:
    """Return the number of significant decimals in ``value`` (capped)."""
    if value is None or not math.isfinite(value):
        return 0
    text = f"{abs(value):.{max_precision}f}".rstrip("0")
    if "." not in text:
        return 0
    return min(len(text.split(".")[1]), max_precision)


def make_price(value: float | None, instrument: Instrument | None = None) -> Price:
    """Keep inbound executions and adjusted quotes finer than the order tick."""
    value = 0.0 if value is None else value
    if not _finite_number(value):
        raise ValueError("Invalid OpenD price")
    precision = max(instrument.price_precision if instrument is not None else 0, infer_precision(value))
    return Price(value, precision)


def make_qty(value: float | None, instrument: Instrument | None = None) -> Quantity:
    """Preserve reported fractions, independently of the order size increment."""
    value = 0.0 if value is None else value
    if not _finite_number(value) or value < 0:
        raise ValueError("Invalid OpenD quantity")
    precision = instrument.size_precision if instrument is not None else 0
    if type(value) is float and not value.is_integer():
        precision = max(precision, infer_precision(value))
    quantity = Quantity(value, precision)
    if value and not quantity.raw:
        raise ValueError("OpenD quantity is below Nautilus precision")
    return quantity


def seconds_to_ns(seconds: float | None, default: int) -> int:
    """Convert a Futu epoch-seconds timestamp to nanoseconds, or ``default``."""
    if not _finite_number(seconds) or not 0 < seconds < 2**64 / 1_000_000_000:
        return default
    if int(seconds) == seconds:
        return int(seconds) * 1_000_000_000
    # Multiplying a large binary float directly can shift a millisecond boundary.
    return int(Decimal(str(seconds)) * 1_000_000_000)


def event_time_ns(row: dict, instrument_id: InstrumentId, default: int, prefix: str = "") -> int:
    """Prefer epoch seconds. Older gateways may only supply a market-local label."""
    stamp = row.get(prefix + "timestamp")
    label = row.get(prefix + "time")
    if stamp is None and _finite_number(label):
        stamp = label
    if ns := seconds_to_ns(stamp, 0):
        return ns
    if not label:
        return default
    try:
        local = datetime.fromisoformat(label)
        if local.tzinfo is None:
            market, _ = instrument_id_to_futu_security(instrument_id)
            local = local.replace(tzinfo=ZoneInfo(FUTU_QOT_MARKET_TO_TZ[market]))
            if local.utcoffset() != local.replace(fold=1).utcoffset():
                # Local clock time is ambiguous or nonexistent across a DST change.
                raise ValueError("ambiguous or nonexistent market time")
        ns = int(local.replace(microsecond=0).timestamp()) * 1_000_000_000 + local.microsecond * 1000
    except (ValueError, TypeError, KeyError, OSError, OverflowError) as exc:
        raise ValueError("Invalid OpenD market time") from exc
    if not 0 < ns < 2**64:
        raise ValueError("OpenD market time is out of range")
    return ns


def _volume_value(row: dict, field: str = "volume") -> int | float | None:
    """Prefer an explicit high-precision value, including zero."""
    value = row.get(f"hp_{field}")
    if value is None:
        value = row.get(field)
    return value


def _market_volume(row: dict, instrument: Instrument | None) -> Quantity | None:
    value = _volume_value(row)
    if not _finite_number(value) or value < 0:
        return None
    return make_qty(value, instrument)


# ---------------------------------------------------------------------------
# Bar specification mappings
# ---------------------------------------------------------------------------


def bar_spec_to_futu_kl_type(spec: BarSpecification) -> int | None:
    """OpenD publishes trade bars only. Never label them as bid, ask or midpoint bars."""
    return _BAR_SPEC_TO_KL_TYPE.get(spec)


def bar_spec_to_futu_sub_type(spec: BarSpecification) -> int | None:
    """Convert NautilusTrader BarSpecification to Futu SubType (for subscriptions)."""
    kl_type = bar_spec_to_futu_kl_type(spec)
    if kl_type is None:
        return None
    return FUTU_KL_TYPE_TO_SUB_TYPE.get(kl_type)


def futu_sub_type_to_kl_type(sub_type: int) -> int | None:
    """Convert a K-line SubType to the KLType found in push payloads."""
    return FUTU_SUB_TYPE_TO_KL_TYPE.get(sub_type)


# One canonical mapping keeps subscriptions, pushes and historical requests aligned.
_KL_TYPE_TO_BAR_SPEC: dict[int, BarSpecification] = {
    FUTU_KL_TYPE_1MIN: BarSpecification(1, BarAggregation.MINUTE, PriceType.LAST),
    FUTU_KL_TYPE_3MIN: BarSpecification(3, BarAggregation.MINUTE, PriceType.LAST),
    FUTU_KL_TYPE_5MIN: BarSpecification(5, BarAggregation.MINUTE, PriceType.LAST),
    FUTU_KL_TYPE_10MIN: BarSpecification(10, BarAggregation.MINUTE, PriceType.LAST),
    FUTU_KL_TYPE_15MIN: BarSpecification(15, BarAggregation.MINUTE, PriceType.LAST),
    FUTU_KL_TYPE_30MIN: BarSpecification(30, BarAggregation.MINUTE, PriceType.LAST),
    FUTU_KL_TYPE_60MIN: BarSpecification(1, BarAggregation.HOUR, PriceType.LAST),
    FUTU_KL_TYPE_120MIN: BarSpecification(2, BarAggregation.HOUR, PriceType.LAST),
    FUTU_KL_TYPE_180MIN: BarSpecification(3, BarAggregation.HOUR, PriceType.LAST),
    FUTU_KL_TYPE_240MIN: BarSpecification(4, BarAggregation.HOUR, PriceType.LAST),
    FUTU_KL_TYPE_DAY: BarSpecification(1, BarAggregation.DAY, PriceType.LAST),
    FUTU_KL_TYPE_WEEK: BarSpecification(1, BarAggregation.WEEK, PriceType.LAST),
    FUTU_KL_TYPE_MONTH: BarSpecification(1, BarAggregation.MONTH, PriceType.LAST),
    FUTU_KL_TYPE_QUARTER: BarSpecification(3, BarAggregation.MONTH, PriceType.LAST),
    FUTU_KL_TYPE_YEAR: BarSpecification(1, BarAggregation.YEAR, PriceType.LAST),
}
_BAR_SPEC_TO_KL_TYPE = {spec: kind for kind, spec in _KL_TYPE_TO_BAR_SPEC.items()}


def futu_kl_type_to_bar_spec(kl_type: int) -> BarSpecification | None:
    """Convert Futu KLType to the canonical NautilusTrader BarSpecification."""
    return _KL_TYPE_TO_BAR_SPEC.get(kl_type)


def bar_spec_duration_ns(spec: BarSpecification) -> int:
    """Nominal bar duration in nanoseconds (calendar months approximated as 30 days)."""
    if spec.aggregation == BarAggregation.MINUTE:
        return spec.step * 60 * 1_000_000_000
    if spec.aggregation == BarAggregation.HOUR:
        return spec.step * 3_600 * 1_000_000_000
    if spec.aggregation == BarAggregation.DAY:
        return spec.step * 86_400 * 1_000_000_000
    if spec.aggregation == BarAggregation.WEEK:
        return spec.step * 7 * 86_400 * 1_000_000_000
    if spec.aggregation == BarAggregation.MONTH:
        return spec.step * 30 * 86_400 * 1_000_000_000
    if spec.aggregation == BarAggregation.YEAR:
        return spec.step * 365 * 86_400 * 1_000_000_000
    return 0


# ---------------------------------------------------------------------------
# Ticks
# ---------------------------------------------------------------------------


def _quote_tick(
    instrument_id: InstrumentId,
    instrument: Instrument | None,
    bid: float,
    ask: float,
    bid_vol: float,
    ask_vol: float,
    ts_event: int,
    ts_init: int,
) -> QuoteTick:
    # Nautilus requires identical precision on both sides. A price such as
    # 2.50 arrives as 2.5, so inferring each side independently loses scale.
    if not all(_finite_number(v) for v in (bid, ask, bid_vol, ask_vol)) or bid_vol < 0 or ask_vol < 0:
        raise ValueError("Invalid OpenD quote price or volume")
    price_precision = max(infer_precision(bid), infer_precision(ask), instrument.price_precision if instrument else 0)
    size_precision = max(infer_precision(bid_vol), infer_precision(ask_vol), instrument.size_precision if instrument else 0)
    bid_price = Price(bid, price_precision)
    ask_price = Price(ask, price_precision)
    bid_size = Quantity(bid_vol, size_precision)
    ask_size = Quantity(ask_vol, size_precision)
    return QuoteTick(
        instrument_id=instrument_id,
        bid_price=bid_price,
        ask_price=ask_price,
        bid_size=bid_size,
        ask_size=ask_size,
        ts_event=ts_event,
        ts_init=ts_init,
    )


def parse_futu_quote_tick(
    data: dict[str, Any],
    instrument_id: InstrumentId,
    ts_init: int,
    instrument: Instrument | None = None,
) -> QuoteTick:
    """Parse a Futu basic quote / snapshot dict to a ``QuoteTick``.

    Prefers real ``bid_price``/``ask_price``/``bid_vol``/``ask_vol`` fields
    (present in ``get_security_snapshot``).  Falls back to ``cur_price`` and
    ``price_spread`` for BasicQot payloads, which carry no bid/ask.
    """
    ts_event = event_time_ns(data, instrument_id, ts_init, "update_")

    bid = data.get("bid_price")
    ask = data.get("ask_price")
    if bid and ask:
        bid_vol = _volume_value(data, "bid_vol") or 0
        ask_vol = _volume_value(data, "ask_vol") or 0
    else:
        bid = float(data.get("cur_price") or 0)
        spread = float(data.get("price_spread") or 0)
        precision = max(infer_precision(bid), infer_precision(spread), instrument.price_precision if instrument else 0)
        ask = round(bid + spread, precision)
        bid_vol = ask_vol = _volume_value(data) or 0
    return _quote_tick(instrument_id, instrument, bid, ask, bid_vol, ask_vol, ts_event, ts_init)


def _book_timestamp(data: dict, ts_init: int) -> int:
    return seconds_to_ns(
        max(
            float(data.get("svr_recv_time_bid_timestamp") or 0),
            float(data.get("svr_recv_time_ask_timestamp") or 0),
        ),
        ts_init,
    )


def parse_order_book_to_quote_tick(
    data: dict[str, Any],
    instrument_id: InstrumentId,
    ts_init: int,
    instrument: Instrument | None = None,
) -> QuoteTick | None:
    """Build a level-1 ``QuoteTick`` from an order book push/snapshot dict.

    Returns ``None`` when either side is empty (e.g. auction phase).
    """
    bids = data.get("bids") or []
    asks = data.get("asks") or []
    if not bids or not asks:
        return None
    best_bid = bids[0]
    best_ask = asks[0]
    if not isinstance(best_bid, dict) or not isinstance(best_ask, dict):
        return None
    bid_vol, ask_vol = _volume_value(best_bid), _volume_value(best_ask)
    if not _finite_number(bid_vol) or not _finite_number(ask_vol) or bid_vol <= 0 or ask_vol <= 0:
        return None
    if not _finite_number(best_bid.get("price")) or not _finite_number(best_ask.get("price")):
        return None
    ts_event = _book_timestamp(data, ts_init)
    return _quote_tick(
        instrument_id, instrument, best_bid["price"], best_ask["price"],
        bid_vol, ask_vol, ts_event, ts_init,
    )


def parse_futu_trade_tick(
    data: dict[str, Any],
    instrument_id: InstrumentId,
    ts_init: int,
    instrument: Instrument | None = None,
) -> TradeTick | None:
    """Parse Futu ticker to NautilusTrader TradeTick.

    Returns ``None`` for prints without a valid price or positive quantity.
    """
    volume = _market_volume(data, instrument)
    price = data.get("price")
    if volume is None or volume.raw == 0 or not _finite_number(price) or price == 0:
        return None
    direction = data.get("dir", 0)
    if direction == FUTU_TICKER_DIR_BID:
        aggressor_side = AggressorSide.BUYER
    elif direction == FUTU_TICKER_DIR_ASK:
        aggressor_side = AggressorSide.SELLER
    else:
        aggressor_side = AggressorSide.NO_AGGRESSOR

    ts_event = event_time_ns(data, instrument_id, ts_init)
    sequence = data.get("sequence")
    if sequence is not None and (type(sequence) is not int or not -(2**63) <= sequence < 2**63):
        return None
    trade_id = str(sequence) if sequence else f"{ts_event}"

    return TradeTick(
        instrument_id=instrument_id,
        price=make_price(data["price"], instrument),
        size=volume,
        aggressor_side=aggressor_side,
        trade_id=TradeId(trade_id),
        ts_event=ts_event,
        ts_init=ts_init,
    )


# ---------------------------------------------------------------------------
# Bars
# ---------------------------------------------------------------------------


class BarVolumeOutOfRange(ValueError):
    """OpenD volume exceeds this NautilusTrader build's Quantity range."""


def parse_futu_bar(
    kl: dict[str, Any],
    bar_type: BarType,
    instrument: Instrument | None = None,
    ts_init: int | None = None,
    is_revision: bool = False,
) -> Bar | None:
    """Parse one Futu K-line dict to a ``Bar`` (``None`` for blank placeholders).

    Preserve OpenD's own timestamp, which may label a period end for
    intraday data. Historical ``ts_init`` defaults to the same value.
    """
    if kl.get("is_blank", False):
        return None

    value = _validated_bar_volume(kl)
    ts_ns = event_time_ns(kl, bar_type.instrument_id, 0)
    return _make_bar(kl, bar_type, instrument, value, ts_ns, ts_init, is_revision)


def _validated_bar_volume(kl: dict) -> int | float:
    """Reject incomplete OHLCV data, independently of local Quantity limits."""
    if not all(_finite_number(kl.get(field)) for field in ("open_price", "high_price", "low_price", "close_price")):
        raise ValueError("Missing or invalid OpenD OHLC prices")
    value = _volume_value(kl)
    if not _finite_number(value) or value < 0:
        raise ValueError("Missing or invalid OpenD K-line volume")
    return value


def _make_bar(
    kl: dict,
    bar_type: BarType,
    instrument: Instrument | None,
    value: int | float,
    ts_ns: int,
    ts_init: int | None = None,
    is_revision: bool = False,
) -> Bar:
    if value > QUANTITY_MAX:
        raise BarVolumeOutOfRange(
            f"OpenD K-line volume {value} at {kl.get('time') or kl.get('timestamp')} exceeds "
            f"NautilusTrader QUANTITY_MAX={int(QUANTITY_MAX)}. Use a shorter period or raw get_history_kl()."
        )
    volume = make_qty(value, instrument)

    return Bar(
        bar_type=bar_type,
        open=make_price(kl["open_price"], instrument),
        high=make_price(kl["high_price"], instrument),
        low=make_price(kl["low_price"], instrument),
        close=make_price(kl["close_price"], instrument),
        volume=volume,
        ts_event=ts_ns,
        ts_init=ts_init if ts_init is not None else ts_ns,
        is_revision=is_revision,
    )


def parse_futu_history(
    rows: list[dict],
    bar_type: BarType,
    instrument: Instrument | None,
    *,
    start_ns: int | None,
    end_ns: int | None,
) -> list[Bar]:
    """Validate every row, then materialize only the latest in-range revisions."""
    selected: dict[int, tuple[dict, int | float]] = {}
    for row in rows:
        if row.get("is_blank", False):
            continue
        value = _validated_bar_volume(row)
        stamp = event_time_ns(row, bar_type.instrument_id, 0)
        if not stamp:
            raise ValueError("Missing OpenD history timestamp")
        if (start_ns is None or stamp >= start_ns) and (end_ns is None or stamp <= end_ns):
            # The first K-line on a new page can revise the previous page's last one.
            selected[stamp] = row, value
    return [
        _make_bar(row, bar_type, instrument, value, stamp)
        for stamp, (row, value) in sorted(selected.items())
    ]


def parse_futu_bars(
    kl_data: list[dict[str, Any]],
    bar_type: BarType,
    instrument: Instrument | None = None,
    ts_init: int | None = None,
) -> list[Bar]:
    """Parse Futu K-line data to NautilusTrader Bars (blank bars skipped)."""
    bars: list[Bar] = []
    for kl in kl_data:
        bar = parse_futu_bar(kl, bar_type, instrument, ts_init)
        if bar is not None:
            bars.append(bar)
    return bars


# ---------------------------------------------------------------------------
# Order book
# ---------------------------------------------------------------------------


def _book_order(level: dict, side: OrderSide, instrument: Instrument | None) -> BookOrder | None:
    if not isinstance(level, dict):
        return None
    volume = _volume_value(level)
    if not _finite_number(volume) or volume <= 0 or not _finite_number(level.get("price")):
        return None
    return BookOrder(
        side=side,
        price=make_price(level["price"], instrument),
        size=make_qty(volume, instrument),
        order_id=0,
    )


def parse_order_book_depth(
    data: dict[str, Any],
    instrument_id: InstrumentId,
    ts_init: int,
    instrument: Instrument | None = None,
    depth: int = 10,
    sequence: int = 0,
) -> OrderBookDepth10:
    """Retain actual per-level counts and pad missing levels with Nautilus null orders."""
    def levels(key: str, side: OrderSide) -> tuple[list[BookOrder], list[int]]:
        orders = []
        counts = []
        for level in (data.get(key) or [])[: min(10, depth) if depth > 0 else 10]:
            order = _book_order(level, side, instrument)
            if order is not None:
                orders.append(order)
                counts.append(max(0, level.get("order_count") or 0))
        orders.extend([nt_data.NULL_ORDER] * (10 - len(orders)))
        counts.extend([0] * (10 - len(counts)))
        return orders, counts

    bids, bid_counts = levels("bids", OrderSide.BUY)
    asks, ask_counts = levels("asks", OrderSide.SELL)
    return OrderBookDepth10(
        instrument_id=instrument_id,
        bids=bids,
        asks=asks,
        bid_counts=bid_counts,
        ask_counts=ask_counts,
        flags=RecordFlag.F_SNAPSHOT | RecordFlag.F_LAST,
        sequence=sequence,
        ts_event=_book_timestamp(data, ts_init),
        ts_init=ts_init,
    )


def parse_push_order_book(
    data: dict[str, Any],
    instrument_id: InstrumentId,
    ts_init: int,
    instrument: Instrument | None = None,
    depth: int = 0,
    sequence: int = 0,
) -> OrderBookDeltas:
    """Parse a Futu order book push/snapshot into ``OrderBookDeltas``.

    Futu always sends the full book, so this emits ``CLEAR`` followed by one
    ``ADD`` per level (L2 semantics, ``order_id=0``).  The final delta carries
    ``F_LAST`` so the book applies the batch atomically; ``depth`` (>0)
    truncates each side.
    """
    ts_event = _book_timestamp(data, ts_init)
    bids = data.get("bids") or []
    asks = data.get("asks") or []
    if depth and depth > 0:
        bids = bids[:depth]
        asks = asks[:depth]

    deltas: list[OrderBookDelta] = [
        OrderBookDelta.clear(
            instrument_id=instrument_id,
            ts_event=ts_event,
            ts_init=ts_init,
            sequence=sequence,
        )
    ]
    # Nautilus requires `flags` to carry F_SNAPSHOT on the clear of a snapshot
    deltas[0] = OrderBookDelta(
        instrument_id=instrument_id,
        action=BookAction.CLEAR,
        order=deltas[0].order,
        flags=RecordFlag.F_SNAPSHOT,
        sequence=sequence,
        ts_event=ts_event,
        ts_init=ts_init,
    )

    for side, levels in ((OrderSide.BUY, bids), (OrderSide.SELL, asks)):
        for level in levels:
            order = _book_order(level, side, instrument)
            if order is None:
                continue
            deltas.append(
                OrderBookDelta(
                    instrument_id=instrument_id,
                    action=BookAction.ADD,
                    order=order,
                    flags=0,
                    sequence=sequence,
                    ts_event=ts_event,
                    ts_init=ts_init,
                )
            )

    last = deltas[-1]
    deltas[-1] = OrderBookDelta(
        instrument_id=instrument_id,
        action=last.action,
        order=last.order,
        flags=last.flags | RecordFlag.F_LAST,
        sequence=sequence,
        ts_event=ts_event,
        ts_init=ts_init,
    )
    return OrderBookDeltas(instrument_id=instrument_id, deltas=deltas)
