"""Order-level fee reports. OpenD supplies no currency or per-fill allocation here."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

from nautilus_trader.model.identifiers import AccountId, InstrumentId, VenueOrderId


@dataclass(frozen=True, slots=True)
class FutuOrderFeeItem:
    """One broker fee component, including optional labels and signed adjustments."""

    title: str | None
    value: Decimal | None


@dataclass(frozen=True, slots=True)
class FutuOrderFeeReport:
    """Fees for one requested order, in the units returned by OpenD.

    An unresolved order has no order_id_ex. If no fee row was returned,
    available is False. OpenD may return a row with only a breakdown or only
    a total, and may explicitly report zero.
    """

    account_id: AccountId
    instrument_id: InstrumentId
    venue_order_id: VenueOrderId
    order_id_ex: str | None
    available: bool
    fee_amount: Decimal | None
    fee_items: tuple[FutuOrderFeeItem, ...]


def _amount(value: float | None) -> Decimal | None:
    if value is None:
        return None
    try:
        amount = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError("Invalid OpenD fee amount") from exc
    if not amount.is_finite():
        raise ValueError("Non-finite OpenD fee amount")
    return amount


def fee_report(
    account_id: AccountId,
    instrument_id: InstrumentId,
    venue_order_id: VenueOrderId,
    order_id_ex: str | None,
    row: dict | None,
) -> FutuOrderFeeReport:
    """Keep missing values distinct from zero, without summing or rounding components."""
    return FutuOrderFeeReport(
        account_id=account_id,
        instrument_id=instrument_id,
        venue_order_id=venue_order_id,
        order_id_ex=order_id_ex,
        available=row is not None,
        fee_amount=_amount(row.get("fee_amount")) if row is not None else None,
        fee_items=tuple(
            FutuOrderFeeItem(item.get("title"), _amount(item.get("value")))
            for item in ((row or {}).get("fee_list") or ())
        ),
    )
