"""Local diagnostics for order commands with no corresponding order transition."""

from __future__ import annotations

from dataclasses import dataclass
from typing import ClassVar, Literal

from nautilus_trader.model.identifiers import AccountId, ClientOrderId, InstrumentId, VenueOrderId

type OrderOperation = Literal["submit", "modify", "cancel"]
type CommandOutcome = Literal["NOT_SENT", "REJECTED", "UNKNOWN"]


@dataclass(frozen=True, slots=True)
class FutuOrderCommandIssue:
    """A command outcome for the caller to reconcile, independent of order status."""

    TOPIC: ClassVar[str] = "events.futu.order_command_issue"

    account_id: AccountId
    instrument_id: InstrumentId
    client_order_id: ClientOrderId
    venue_order_id: VenueOrderId | None
    operation: OrderOperation
    outcome: CommandOutcome
    ts_init: int
