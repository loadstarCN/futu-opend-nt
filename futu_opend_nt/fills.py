"""Broker revisions to fills that have already reached the execution engine."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import ClassVar, Literal

from nautilus_trader.model.identifiers import AccountId, ClientOrderId, InstrumentId, TradeId, VenueOrderId


@dataclass(frozen=True, slots=True)
class FutuFillRevision:
    """Local notice for reconciliation. Quantities and prices are replacements, never deltas."""

    TOPIC: ClassVar[str] = "events.futu.fill_revision"

    account_id: AccountId
    instrument_id: InstrumentId
    client_order_id: ClientOrderId
    venue_order_id: VenueOrderId
    trade_id: TradeId
    status: Literal["CANCELLED", "CHANGED"]
    quantity: Decimal | None
    price: Decimal | None
    ts_event: int
    ts_init: int
