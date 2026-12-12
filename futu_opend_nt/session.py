"""Local session transitions for the two consumers of an OpenD connection."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import ClassVar, Literal

from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.model.identifiers import ClientId

type SessionKind = Literal["data", "execution"]
type SessionState = Literal["CONNECTING", "RECOVERING", "READY", "DEGRADED", "OFFLINE"]

_LOG = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class FutuSessionStatus:
    """Adapter readiness at a transition, independent of the underlying TCP socket."""

    TOPIC: ClassVar[str] = "events.futu.session_status"

    client_id: ClientId
    kind: SessionKind
    state: SessionState
    generation: int | None
    incompatible_streams: int
    ts_init: int


class SessionMonitor:
    """Publish transitions once and never let a subscriber interrupt recovery."""

    def __init__(self, bus: MessageBus, clock: LiveClock, client_id: ClientId, kind: SessionKind) -> None:
        self._bus = bus
        self._clock = clock
        self._client_id = client_id
        self._kind = kind
        self.last: FutuSessionStatus | None = None

    def update(self, state: SessionState, generation: int | None = None, incompatible: int = 0) -> None:
        previous = self.last
        if previous is not None and (
            previous.state == state
            and previous.generation == generation
            and previous.incompatible_streams == incompatible
        ):
            return
        self.last = FutuSessionStatus(
            self._client_id, self._kind, state, generation, incompatible, self._clock.timestamp_ns(),
        )
        try:
            self._bus.publish(topic=FutuSessionStatus.TOPIC, msg=self.last, external_pub=False)
        except Exception:
            _LOG.warning("A local FutuSessionStatus subscriber failed")
