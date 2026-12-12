"""Futu live execution client for NautilusTrader."""

from __future__ import annotations

import asyncio
from collections import Counter, OrderedDict
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from itertools import batched
from math import isfinite
from string import hexdigits
from time import monotonic
from typing import Any

from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.core.datetime import dt_to_unix_nanos
from nautilus_trader.execution.messages import CancelOrder, QueryAccount, SubmitOrderList
from nautilus_trader.execution.reports import (
    FillReport,
    OrderStatusReport,
    PositionStatusReport,
)
from nautilus_trader.live.execution_client import LiveExecutionClient
from nautilus_trader.model.enums import (
    AccountType,
    LiquiditySide,
    OmsType,
    OrderSide,
    OrderStatus,
    OrderType,
    TimeInForce,
)
from nautilus_trader.model.identifiers import (
    AccountId,
    ClientId,
    ClientOrderId,
    InstrumentId,
    VenueOrderId,
)
from nautilus_trader.model.instruments import OptionContract, OptionSpread
from nautilus_trader.model.objects import AccountBalance, Currency, MarginBalance, Money, Price, Quantity
from nautilus_trader.model.orders import Order

from futu_opend_nt.commands import CommandOutcome, FutuOrderCommandIssue, OrderOperation
from futu_opend_nt.common import (
    instrument_id_to_futu_security,
    log_futu_notify,
    security_ids,
)
from futu_opend_nt.config import FutuExecClientConfig
from futu_opend_nt.connection import FutuConnectionManager, outcome_unknown
from futu_opend_nt.constants import (
    FUTU_ACC_TYPE_CASH,
    FUTU_ACC_TYPE_MARGIN,
    FUTU_COMBO_ORDER_RELEASE,
    FUTU_CURRENCY_USD,
    FUTU_FILL_STATUS_CANCELLED,
    FUTU_FILL_STATUS_CHANGED,
    FUTU_MODIFY_ORDER_OP_CANCEL,
    FUTU_MODIFY_ORDER_OP_NORMAL,
    FUTU_ORDER_SESSION_RELEASE,
    FUTU_ORDER_SESSIONS,
    FUTU_ORDER_STATUS_ACTIVE,
    FUTU_ORDER_STATUS_FILL_CANCELLED,
    FUTU_ORDER_STATUS_TIMEOUT,
    FUTU_PROTO_NOTIFY,
    FUTU_PROTO_TRD_FILL,
    FUTU_PROTO_TRD_ORDER,
    FUTU_SIM_ACC_TYPE_OPTION,
    FUTU_SIM_ACC_TYPE_STOCK,
    FUTU_SIM_ACC_TYPE_STOCK_AND_OPTION,
    FUTU_TRD_ENV_REAL,
    FUTU_TRD_ENV_SIMULATE,
    FUTU_TRD_MARKET_CN,
    FUTU_TRD_MARKET_HKCC,
    FUTU_TRD_MARKET_TO_CURRENCY,
    FUTU_TRD_MARKET_TO_FUTU_CURRENCY,
    FUTU_TRD_MARKET_US,
    FUTU_VENUE,
    VENUE_TO_FUTU_TRD_MARKET,
    VENUE_TO_FUTU_TRD_SEC_MARKET,
)
from futu_opend_nt.fees import FutuOrderFeeReport, fee_report
from futu_opend_nt.fills import FutuFillGap, FutuFillRevision
from futu_opend_nt.parsing.accounts import FundsSnapshot, active_account, parse_funds
from futu_opend_nt.parsing.accounts import parse_funds_to_balance as parse_funds_to_balance
from futu_opend_nt.parsing.accounts import parse_funds_to_balances as parse_funds_to_balances
from futu_opend_nt.parsing.accounts import parse_funds_to_margins as parse_funds_to_margins
from futu_opend_nt.parsing.combo import (
    combo_candidates,
    combo_legs,
    combo_ratios,
    is_combo_row,
    is_spread_id,
    net_price,
    normalize_combo,
    validate_contracts,
)
from futu_opend_nt.parsing.instruments import parse_futu_instrument
from futu_opend_nt.parsing.market_data import event_time_ns, make_price, make_qty
from futu_opend_nt.parsing.orders import (
    build_futu_order_params,
    client_order_id_from_remark,
    consistent_order_totals,
    fill_ids,
    fill_trade_id,
    futu_order_status_to_nautilus,
    futu_trd_side_to_nautilus,
    order_row_id,
    parse_futu_fill_to_report,
    parse_futu_order_to_report,
    parse_futu_position_to_report,
    qot_market_to_currency,
    sec_market_to_qot_market,
    venue_id_value,
    wire_order_values,
)
from futu_opend_nt.session import FutuSessionStatus, SessionMonitor
from futu_opend_nt.trade_queries import (
    TradeQueryLimit,
    fill_revision,
    order_progress,
    trade_history_bounds,
    trade_history_windows,
)

_EXEC_PUSH_PROTOS = [FUTU_PROTO_TRD_ORDER, FUTU_PROTO_TRD_FILL]

# Debounce window for account refreshes triggered by order/fill pushes
_ACCOUNT_REFRESH_DEBOUNCE_SECS = 1.0

# Remember this many recent fill IDs to drop duplicate fill pushes
_SEEN_FILLS_MAX = 10_000
_EARLY_FILL_TTL = 60.0
_EARLY_FILL_LIMIT = 1024
_CONFIRMATION_DELAYS = (1.0, 3.0, 6.0)

# Backwards-compatible aliases
_TRD_MARKET_CURRENCY = FUTU_TRD_MARKET_TO_CURRENCY


class _NotDispatched(ValueError):
    """The adapter has proof that no command was written to OpenD."""


type _OrderTerms = tuple[Quantity, Price | None, Price | None]


@dataclass(frozen=True, slots=True, eq=False)
class _OrderChange:
    """Match a single outstanding amendment or cancellation against broker state."""

    venue_id: VenueOrderId
    market: int
    terms: _OrderTerms | None  # None for cancellations


@dataclass(frozen=True, slots=True)
class _QuerySession:
    """Identity of the OpenD session that owns all pages of a trade query."""

    env: int
    account: int
    markets: frozenset[int]
    generation: int
    channel: int | None
    lifecycle: int


@dataclass(slots=True)
class _ActiveRefresh:
    task: asyncio.Task[list[dict]]
    waiters: int = 0


def _refresh_requested(command: Any) -> bool:
    value = (getattr(command, "params", None) or {}).get("refresh_cache", False)
    if type(value) is not bool:
        raise ValueError(f"{type(command).__name__} refresh_cache must be a boolean")
    return value


@dataclass(slots=True)
class _OrderProgress:
    """Last delivered state, including events queued ahead of the execution cache."""

    updated: int = 0
    filled: float = 0.0
    terminal: OrderStatus | None = None
    terms: _OrderTerms | None = None
    deferred: dict | None = None
    missing_total: bool = False
    superseded: tuple[_OrderTerms, ...] = ()

    def current_terms(self, order: Order) -> _OrderTerms:
        return self.terms or (
            order.quantity, order.price if order.has_price else None, order.trigger_price if order.has_trigger_price else None,
        )

    def record_terms(self, before: _OrderTerms, after: _OrderTerms) -> None:
        if before != after:
            # Several changes can share a broker timestamp. Bound the replay
            # history to one full burst of modifications per working order.
            self.superseded = (*self.superseded, before)[-TradeQueryLimit.CHANGES_PER_WINDOW:]
        self.terms = after

    @property
    def terminal_seen(self) -> bool:
        if self.terminal is not None:
            return True
        if self.deferred is None:
            return False
        status = futu_order_status_to_nautilus(self.deferred["order"]["order_status"])
        return status in (OrderStatus.FILLED, OrderStatus.CANCELED, OrderStatus.REJECTED)


class FutuLiveExecutionClient(LiveExecutionClient):
    """Provides an execution client for Futu OpenD.

    Parameters
    ----------
    loop : asyncio.AbstractEventLoop
        The event loop for the client.
    client : Any
        The Futu Rust client instance.
    msgbus : MessageBus
        The message bus for the client.
    cache : Cache
        The cache for the client.
    clock : LiveClock
        The clock for the client.
    instrument_provider : InstrumentProvider
        The instrument provider.
    config : FutuExecClientConfig
        The execution client configuration.
    connection : FutuConnectionManager, optional
        Shared connection manager (created from ``config`` when omitted).
    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client: Any,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: InstrumentProvider,
        config: FutuExecClientConfig,
        connect_lock: asyncio.Lock | None = None,
        connection: FutuConnectionManager | None = None,
    ) -> None:
        if str(config.account_type).upper() not in ("CASH", "MARGIN"):
            raise ValueError("account_type must be CASH or MARGIN")
        account_type = AccountType.MARGIN if str(config.account_type).upper() == "MARGIN" else AccountType.CASH
        super().__init__(
            loop=loop,
            client_id=ClientId("FUTU"),
            venue=FUTU_VENUE,
            oms_type=OmsType.NETTING,
            instrument_provider=instrument_provider,
            account_type=account_type,
            base_currency=None,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            config=config,
        )
        self._client = client
        self._session_monitor = SessionMonitor(msgbus, clock, self.id, "execution")
        self._config = config
        self._conn = connection or FutuConnectionManager(
            client=client,
            host=config.host,
            port=config.port,
            client_id=config.client_id,
            client_ver=config.client_ver,
            rsa_key_path=config.rsa_key_path,
            request_timeout=config.request_timeout,
        )
        self._acquired = False
        self._lifecycle = 0
        self._recovering = False
        self._refresh_task: asyncio.Task | None = None
        self._submitting: set[str] = set()
        self._submission_ready: dict[str, asyncio.Event] = {}
        self._submitted_ids: OrderedDict[str, None] = OrderedDict()
        self._pending_cancels: dict[str, _OrderChange] = {}
        self._lookup_tasks: dict[str | _OrderChange | VenueOrderId, asyncio.Task] = {}
        self._pending_edits: OrderedDict[str, _OrderChange] = OrderedDict()
        self._accepted: OrderedDict[str, None] = OrderedDict()
        self._order_progress: OrderedDict[str, _OrderProgress] = OrderedDict()
        self._early_fills: OrderedDict[tuple[str, str, str, int | None, int], tuple[float, dict]] = OrderedDict()
        self._sim_totals: OrderedDict[str, tuple[Decimal, Decimal]] = OrderedDict()
        self._delivered_qty: OrderedDict[str, Decimal] = OrderedDict()
        self._connect_lock = connect_lock or asyncio.Lock()  # backwards compat
        self._acc_id = config.acc_id
        self._trd_env = config.trd_env
        self._trd_market = config.trd_market
        self._trd_market_auth_list: list[int] = []
        self._sim_acc_type: int | None = None

        self._push_task: asyncio.Task | None = None
        self._account_refresh_task: asyncio.Task | None = None
        self._push_channel_id: int | None = None
        self._restored_generation: int = -1
        self._use_async_push = hasattr(client, "poll_push_async")
        self._funds_lock = asyncio.Lock()
        self._refresh_needed = False
        # Latest revision and whether an OrderFilled has already been sent.
        self._fill_versions: OrderedDict[tuple[str, str], tuple[tuple[int, int], bool]] = OrderedDict()
        self._query_limit = TradeQueryLimit.for_loop(loop)
        self._active_refreshes: dict[tuple[_QuerySession, int, str], _ActiveRefresh] = {}

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @property
    def session_status(self) -> FutuSessionStatus | None:
        """Latest session transition, or None before the first connection attempt."""
        return self._session_monitor.last

    @property
    def account_id_str(self) -> AccountId:
        return AccountId(f"FUTU-{self._acc_id}")

    def _trd_market_for(self, instrument_id: InstrumentId) -> int:
        """Trading market to route an instrument's orders through."""
        market = VENUE_TO_FUTU_TRD_MARKET.get(instrument_id.venue)
        if market in self._trd_market_auth_list:
            return market
        if market == FUTU_TRD_MARKET_CN and FUTU_TRD_MARKET_HKCC in self._trd_market_auth_list:
            return FUTU_TRD_MARKET_HKCC  # A-shares via Stock Connect
        raise ValueError(f"No authorized trading market for {instrument_id} on {self.account_id_str}")

    def _instrument_for(self, instrument_id: InstrumentId):
        return self._cache.instrument(instrument_id)

    def _owns_order(self, order: Order) -> bool:
        """A shared cache may contain orders from another account or adapter."""
        return (
            order.trader_id == self.trader_id
            and order.account_id in (None, self.account_id_str)
            and self._cache.client_id(order.client_order_id) in (None, self.id)
        )

    def _command_targets(self, command: Any, order: Order) -> bool:
        """Ignore misrouted commands without generating events for another owner."""
        client_id = getattr(command, "client_id", None)
        # NautilusTrader's CancelOrder fills in the venue when client_id is omitted.
        inferred = isinstance(command, CancelOrder) and client_id == ClientId(order.instrument_id.venue.value)
        if (
            self._owns_order(order)
            and (client_id in (None, self.id) or inferred)
            and getattr(command, "trader_id", self.trader_id) == self.trader_id
            and getattr(command, "strategy_id", order.strategy_id) == order.strategy_id
            and getattr(command, "instrument_id", order.instrument_id) == order.instrument_id
            and getattr(command, "client_order_id", order.client_order_id) == order.client_order_id
        ):
            return True
        self._log.error(f"Ignoring misrouted {type(command).__name__} for {order.client_order_id}")
        return False

    def _command_issue(self, order: Order, operation: OrderOperation, outcome: CommandOutcome) -> None:
        issue = FutuOrderCommandIssue(
            account_id=order.account_id or self.account_id_str,
            instrument_id=order.instrument_id, client_order_id=order.client_order_id,
            venue_order_id=order.venue_order_id or self._cache.venue_order_id(order.client_order_id),
            operation=operation, outcome=outcome, ts_init=self._clock.timestamp_ns(),
        )
        try:
            self._msgbus.publish(topic=issue.TOPIC, msg=issue, external_pub=False)
        except Exception:
            self._log.error("Failed to publish FutuOrderCommandIssue to a local handler")

    def _withdraw_unsent(self, order: Order, operation: OrderOperation) -> None:
        """Roll back the pending command only when Nautilus has a prior state."""
        if order.is_closed:
            return
        self._command_issue(order, operation, "NOT_SENT")
        if not self._owns_order(order):
            return
        reason = "Command task canceled before dispatch to OpenD"
        if operation == "submit":
            if self._cache.venue_order_id(order.client_order_id) is None:
                self.generate_order_rejected(
                    strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id, reason=reason, ts_event=self._clock.timestamp_ns(),
                )
            return
        if order.venue_order_id is None:
            return  # no rollback to SUBMITTED before first acceptance
        status = OrderStatus.PENDING_UPDATE if operation == "modify" else OrderStatus.PENDING_CANCEL
        if order.status == status:
            reject = self.generate_order_modify_rejected if operation == "modify" else self.generate_order_cancel_rejected
            reject(
                strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                client_order_id=order.client_order_id, venue_order_id=order.venue_order_id,
                reason=reason, ts_event=self._clock.timestamp_ns(),
            )

    @staticmethod
    def _awaiting_acceptance(order: Order) -> bool:
        return order.status in (OrderStatus.INITIALIZED, OrderStatus.SUBMITTED) or (
            order.venue_order_id is None and order.status in (OrderStatus.PENDING_CANCEL, OrderStatus.PENDING_UPDATE)
        )

    def _accept_once(self, order: Order, venue_id: VenueOrderId, ts_event: int) -> None:
        # LiveExecEngine processes events asynchronously. A second push can
        # arrive before the cache reflects our first OrderAccepted.
        if not self._awaiting_acceptance(order):
            return
        if venue_id.value in self._accepted:
            return
        self.generate_order_accepted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=venue_id,
            ts_event=ts_event,
        )
        self._accepted[venue_id.value] = None
        if len(self._accepted) > _SEEN_FILLS_MAX:
            self._accepted.popitem(last=False)

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    async def _connect(self) -> None:
        """Connect to Futu OpenD for trading."""
        self._log.info("Connecting execution client to Futu OpenD...")
        if self._acquired:
            return
        self._session_monitor.update("CONNECTING")
        try:
            created = await self._conn.acquire()
            self._acquired = True
            self._log.info("Connected to Futu OpenD" if created else "Reusing existing Futu OpenD connection")

            generation = self._conn.generation
            await self._discover_account()
            self._set_account_id(self.account_id_str)

            await self._unlock_if_configured(generation)

            # Register push consumers BEFORE asking OpenD to push so nothing is lost.
            # Gateway notifications (1003) are reported by whichever client opened
            # the connection, so they are logged exactly once.
            if self._push_channel_id is None:
                protos = _EXEC_PUSH_PROTOS + ([FUTU_PROTO_NOTIFY] if created else [])
                self._push_channel_id = await self._conn.start_push(protos)
            await asyncio.to_thread(self._client.sub_acc_push, [self._acc_id], **self._pin(generation))
            self._log.info("Subscribed to OpenD account updates")

            await self._update_account_state(initial=True)
            if generation != self._conn.generation or not self._conn.is_connected:
                raise ConnectionError("OpenD connection changed during initialization")
            self._restored_generation = generation
            if self._config.set_specific_venue:
                self._cache.set_specific_venue(FUTU_VENUE)

            self._push_task = self.create_task(self._run_push_loop())
            if self._config.account_refresh_interval > 0:
                self._account_refresh_task = self.create_task(self._run_account_refresh_loop())
            self._log.info(f"Execution push loop started (channel_id={self._push_channel_id})")
            self._session_monitor.update("READY", generation)
        except (Exception, asyncio.CancelledError) as e:
            if self._acquired:
                await self._disconnect()
            self._session_monitor.update("OFFLINE")
            self._log.error(f"Failed to connect execution client: {e}")
            raise

    async def _discover_account(self) -> None:
        accounts = await asyncio.to_thread(
            self._client.get_acc_list,
            None,  # trd_category
            True,  # need_general_sec_account
        )

        if self._trd_env not in (FUTU_TRD_ENV_REAL, FUTU_TRD_ENV_SIMULATE):
            raise ValueError(f"Unknown trading environment {self._trd_env}")
        matches = [
            acc for acc in accounts
            if active_account(acc, self._trd_env, self._trd_market)
            and (not self._acc_id or acc["acc_id"] == self._acc_id)
        ]
        if not matches:
            raise RuntimeError(
                f"No active account matching acc_id={self._acc_id}, "
                f"trd_env={self._trd_env}, market={self._trd_market}",
            )
        if len(matches) > 1:
            raise RuntimeError("Multiple matching trading accounts, configure acc_id explicitly")
        acc = matches[0]
        if sum(row.get("acc_id") == acc["acc_id"] for row in accounts) != 1:
            raise RuntimeError("Ambiguous OpenD account identifier")
        if (
            self._trd_env == FUTU_TRD_ENV_SIMULATE and self._sim_acc_type not in (None, 0)
            and acc.get("sim_acc_type") != self._sim_acc_type
        ):
            raise RuntimeError("Simulation account type changed during reconnect")
        expected = FUTU_ACC_TYPE_MARGIN if self.account_type == AccountType.MARGIN else FUTU_ACC_TYPE_CASH
        if acc.get("acc_type") in (FUTU_ACC_TYPE_CASH, FUTU_ACC_TYPE_MARGIN) and acc["acc_type"] != expected:
            raise RuntimeError(f"Account type mismatch for {self.account_id_str}, check account_type")
        self._acc_id = acc["acc_id"]
        self._trd_market_auth_list = list(acc["trd_market_auth_list"])
        self._sim_acc_type = acc.get("sim_acc_type")
        self._log.info(f"Authorized markets: {self._trd_market_auth_list}")

    def _pin(self, generation: int) -> dict[str, int]:
        # Native clients atomically compare the generation and capture the same
        # Rust connection. Third-party clients may lack the keyword. Never
        # retry a write on TypeError to probe support.
        if self._acquired and self._conn.generation != generation:
            raise _NotDispatched("OpenD connection changed before dispatch")
        if self._acquired:
            try:
                from futu_opend_nt._rust import PyFutuClient
            except ImportError:
                return {}

            if isinstance(self._client, PyFutuClient):
                return {"expected_generation": generation}
        return {}

    async def _unlock_if_configured(self, generation: int | None = None) -> None:
        digest = self._config.unlock_pwd_md5
        # Trd_UnlockTrade has no environment selector. A paper client must
        # never issue this gateway-wide command, including during recovery.
        if self._trd_env != FUTU_TRD_ENV_REAL or not digest:
            return
        if not isinstance(digest, str) or len(digest) != 32 or any(c not in hexdigits for c in digest):
            raise ValueError("unlock_pwd_md5 must contain exactly 32 hexadecimal characters")
        pin = self._pin(self._conn.generation if generation is None else generation)
        try:
            await asyncio.to_thread(self._client.unlock_trade, True, digest.lower(), self._config.security_firm, **pin)
        except Exception:
            raise RuntimeError("OpenD trade unlock failed, check the gateway") from None
        self._log.info("Trade unlocked")

    async def _disconnect(self) -> None:
        """Disconnect from Futu OpenD."""
        self._lifecycle += 1
        self._restored_generation = -1
        for ready in self._submission_ready.values():
            ready.set()
        self._submission_ready.clear()
        self._log.info("Disconnecting execution client...")
        for task in list(self._lookup_tasks.values()):
            task.cancel()
        if self._lookup_tasks:
            await asyncio.gather(*self._lookup_tasks.values(), return_exceptions=True)
            self._lookup_tasks.clear()
        self._pending_edits.clear()
        self._pending_cancels.clear()
        pending = [refresh.task for refresh in self._active_refreshes.values()]
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
            self._active_refreshes.clear()
        for attr in ("_push_task", "_account_refresh_task", "_refresh_task"):
            task = getattr(self, attr)
            if task is not None:
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
                setattr(self, attr, None)
        if self._push_channel_id is not None and hasattr(self._client, "stop_push"):
            self._client.stop_push(self._push_channel_id)
            self._push_channel_id = None
        self._refresh_needed = False
        self._recovering = False
        self._restored_generation = -1
        self._trd_market_auth_list = []
        self._sim_acc_type = None
        self._session_monitor.update("OFFLINE")
        if not self._acquired:
            return
        self._acquired = False
        try:
            await self._conn.release()
        except Exception as e:
            self._log.error(f"Error disconnecting execution client: {e}")

    async def _poll_push(self) -> dict | None:
        if self._use_async_push:
            return await self._client.poll_push_async(self._push_channel_id)
        return await asyncio.to_thread(self._client.poll_push, self._push_channel_id, 100)

    async def _run_push_loop(self) -> None:
        """Background loop receiving trade push messages."""
        self._log.debug("Execution push loop running")
        try:
            while True:
                try:
                    if not self._conn.is_connected:
                        raise ConnectionError("Disconnected from OpenD")
                    if self._recovering or self._conn.generation != self._restored_generation:
                        try:
                            await self._restore_session()
                        except Exception as exc:
                            self._log.error(f"Session restore failed, retrying: {exc}")
                            await asyncio.sleep(max(0.5, self._config.reconnect_interval))
                            continue
                    msg = await self._poll_push()
                except asyncio.CancelledError:
                    raise
                except ConnectionError as e:
                    self._recovering = True
                    self._session_monitor.update("RECOVERING" if self._config.reconnect else "OFFLINE")
                    self._log.warning(f"Futu OpenD connection lost: {e}")
                    await self._reconnect()
                    continue
                except Exception as e:
                    self._log.error(f"Exec push poll error: {e}")
                    await asyncio.sleep(0.5)
                    continue

                # A peer can replace a shared socket after poll returns but
                # before this task resumes. Reconcile before consuming pushes.
                if msg is None or self._restored_generation != self._conn.generation:
                    continue
                proto_id = msg["proto_id"]
                data = msg["data"]
                try:
                    if proto_id == FUTU_PROTO_TRD_ORDER:
                        self._handle_push_order(data)
                    elif proto_id == FUTU_PROTO_TRD_FILL:
                        self._handle_push_fill(data)
                    elif proto_id == FUTU_PROTO_NOTIFY:
                        log_futu_notify(self._log, data)
                except Exception as e:
                    self._log.error(f"Error handling exec push proto_id={proto_id}: {e}")
        except asyncio.CancelledError:
            self._log.debug("Execution push loop cancelled")

    async def _reconnect(self) -> None:
        if not self._config.reconnect:
            self._log.error("Reconnect disabled; execution client will stay offline")
            await asyncio.sleep(self._config.reconnect_interval)
            return
        self._log.warning(f"Reconnecting in {self._config.reconnect_interval}s...")
        await asyncio.sleep(self._config.reconnect_interval)
        try:
            await self._conn.ensure_connected()
            self._log.info("Execution client reconnected to Futu OpenD")
        except Exception as e:
            self._log.error(f"Execution reconnection failed: {e}")

    async def _restore_session(self) -> None:
        """Do not permit new orders until subscriptions and reconciliation succeed."""
        generation = self._conn.generation
        self._recovering = True
        self._session_monitor.update("RECOVERING")
        self._log.info(f"Restoring trading session (connection generation {generation})")
        await self._discover_account()
        await self._unlock_if_configured(generation)
        await asyncio.to_thread(self._client.sub_acc_push, [self._acc_id], **self._pin(generation))
        await self._update_account_state(initial=True, refresh_cache=bool(self._pin(generation)))
        try:
            report = await self.generate_mass_status()
        finally:
            self.reconciliation_active = False
        if report is None or generation != self._conn.generation or not self._conn.is_connected:
            raise RuntimeError("Incomplete reconciliation, trading session not restored")
        self._send_mass_status_report(report)
        self._restored_generation = generation
        self._recovering = False
        self._session_monitor.update("READY", generation)

    # ------------------------------------------------------------------
    # Account state
    # ------------------------------------------------------------------

    async def _query_account(self, command: QueryAccount) -> None:
        """Handle NautilusTrader's account query without accessing another account."""
        if (
            command.account_id != self.account_id or command.account_id != self.account_id_str
            or command.trader_id != self.trader_id or command.client_id not in (None, self.id)
        ):
            raise ValueError("QueryAccount does not match this execution client")
        refresh = _refresh_requested(command)
        if not self._acquired or self._recovering or self._restored_generation != self._conn.generation:
            self._log.warning("Cannot query balances until the trading session is ready")
            return
        await self._update_account_state(refresh_cache=refresh)

    async def _update_account_state(self, initial: bool = False, *, refresh_cache: bool = False) -> None:
        """Only publish observed balances. Missing funds must never look like a zero account."""
        snapshot = await self._get_funds_snapshot(refresh_cache=refresh_cache)
        if snapshot is None or not snapshot.balances:
            if initial:
                raise RuntimeError("Cannot initialize account without confirmed balances")
            self._log.warning("Account refresh failed; keeping last known balances")
            return
        self.generate_account_state(
            balances=snapshot.balances,
            margins=snapshot.margins,
            reported=True,
            ts_event=self._clock.timestamp_ns(),
            info={"futu_balance_sources": snapshot.sources},
        )
        self._log.debug(f"Updated OpenD balances for {len(snapshot.balances)} currencies")

    async def _get_account_balance(self) -> list[AccountBalance]:
        """Backwards-compatible wrapper returning balances only (empty on failure)."""
        result = await self._get_account_balances()
        return result[0] if result is not None else []

    async def _read_funds(self, refresh_cache: bool) -> dict:
        """Serialize balance reads, letting cached requests pass during a quota wait."""
        session = self._query_session()
        market = self._trd_market
        currency = FUTU_TRD_MARKET_TO_FUTU_CURRENCY.get(market, FUTU_CURRENCY_USD)
        window = self._query_limit.window(session.account, "get_funds") if refresh_cache else None
        while True:
            async with self._funds_lock:
                self._check_query_session(session, market)
                delay = window.reserve_or_delay() if window is not None else 0.0
                if not delay:
                    options = {"refresh_cache": True} if refresh_cache else {}
                    return await self._read_trade(
                        session, market, self._client.get_funds, currency, **options, **self._pin(session.generation),
                    )
            await asyncio.sleep(delay)

    async def _get_account_balances(
        self, *, refresh_cache: bool = False,
    ) -> tuple[list[AccountBalance], list[MarginBalance]] | None:
        """Query funds; ``None`` when OpenD could not be queried."""
        snapshot = await self._get_funds_snapshot(refresh_cache=refresh_cache)
        return (snapshot.balances, snapshot.margins) if snapshot else None

    async def _get_funds_snapshot(self, *, refresh_cache: bool) -> FundsSnapshot | None:
        currency = Currency.from_str(FUTU_TRD_MARKET_TO_CURRENCY.get(self._trd_market, "USD"))
        try:
            funds = await self._read_funds(refresh_cache)
        except Exception as e:
            self._log.warning(f"Failed to get funds: {e}")
            return None

        if not isinstance(funds, dict) or (funds.get("cash") is None and not funds.get("cash_info_list")):
            return None
        try:
            return parse_funds(funds, currency, margin_account=self.account_type == AccountType.MARGIN)
        except (ArithmeticError, TypeError, ValueError):
            self._log.warning("Invalid OpenD account snapshot, discarding the entire update")
            return None

    def _schedule_account_refresh(self) -> None:
        """Coalesce bursts but refresh again if a fill arrived during the read."""
        self._refresh_needed = True
        if self._refresh_task is not None and not self._refresh_task.done():
            return

        async def _refresh() -> None:
            while self._refresh_needed:
                await asyncio.sleep(_ACCOUNT_REFRESH_DEBOUNCE_SECS)
                self._refresh_needed = False
                try:
                    await self._update_account_state()
                except Exception as e:
                    self._log.warning(f"Account refresh failed: {e}")

        self._refresh_task = self.create_task(_refresh())

    async def _run_account_refresh_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(self._config.account_refresh_interval)
                try:
                    await self._update_account_state()
                except Exception as e:
                    self._log.warning(f"Periodic account refresh failed: {e}")
        except asyncio.CancelledError:
            pass

    # ------------------------------------------------------------------
    # Push handlers
    # ------------------------------------------------------------------

    def _matches_order(self, order: Order, row: dict) -> bool:
        """Never bind a remark from another symbol, market or side to a local order."""
        if not self._owns_order(order):
            return False
        if is_combo_row(row):
            return combo_candidates(row).get(order.instrument_id) == order.side
        if is_spread_id(order.instrument_id):
            return False
        market = row.get("sec_market")
        side = row.get("trd_side")
        if side is None:
            return False
        try:
            matched_side = futu_trd_side_to_nautilus(side)
        except ValueError:
            return False
        return (
            row.get("code") == order.instrument_id.symbol.value
            and (market is None or market == VENUE_TO_FUTU_TRD_SEC_MARKET.get(order.instrument_id.venue))
            and matched_side == order.side
        )

    def _index_venue_id(self, order: Order, venue_id: VenueOrderId) -> bool:
        """An early push and a later acknowledgment must agree in both directions."""
        cid = order.client_order_id
        existing = self._cache.venue_order_id(cid)
        indexed = self._cache.client_order_id(venue_id)
        if existing not in (None, venue_id) or indexed not in (None, cid):
            self._log.error(f"Conflicting order mapping for {cid} -> {venue_id}, already bound to {existing} / {indexed}")
            return False
        if indexed is None:
            self._cache.add_venue_order_id(cid, venue_id)
        if ready := self._submission_ready.get(cid.value):
            ready.set()
        return True

    def _bound_order(self, venue_id: VenueOrderId, row: dict) -> Order | None:
        """Resolve local identity without changing the cache during a read."""
        indexed = self._cache.client_order_id(venue_id)
        client_id = indexed or client_order_id_from_remark(row.get("remark"))
        if client_id is None:
            return None
        order = self._cache.order(client_id)
        if (
            order is None or not self._matches_order(order, row)
            or order.venue_order_id not in (None, venue_id)
            or self._cache.venue_order_id(client_id) not in (None, venue_id)
        ):
            return None
        if (
            indexed is None and order.status in (OrderStatus.INITIALIZED, OrderStatus.RELEASED)
            and client_id.value not in self._submitting and client_id.value not in self._lookup_tasks
        ):
            return None  # an external remark is not proof of local submission
        return order

    def _resolve_order(self, order_id: Any, row: dict) -> Order | None:
        venue_id = VenueOrderId(str(order_id))
        order = self._bound_order(venue_id, row)
        return order if order is not None and self._index_venue_id(order, venue_id) else None

    def _handle_push_order(self, data: dict) -> None:
        """Handle order update push (proto 2208)."""
        try:
            if data.get("trd_env") != self._trd_env or data.get("acc_id") != self._acc_id:
                return

            order_data = data.get("order")
            if order_data is None:
                self._log.warning("Push order missing 'order' key")
                return
            for market in (data.get("trd_market"), order_data.get("trd_market")):
                if market and market not in self._trd_market_auth_list:
                    return
            order_status_int = order_data.get("order_status")
            if order_status_int is None:
                self._log.warning("Push order missing 'order_status'")
                return
            is_combo = is_combo_row(order_data)
            if is_combo and (self._trd_env != FUTU_TRD_ENV_SIMULATE or data.get("trd_market") not in (None, FUTU_TRD_MARKET_US)):
                return
            order_id = order_row_id(order_data)
            if order_id is None:
                self._log.warning("Push order missing venue order ID")
                return

            order = self._resolve_order(order_id, order_data)
            if order is None:
                self._log.debug(f"Order push for unknown/external order_id={order_id} ignored")
                return

            if is_combo:
                order_data = normalize_combo(order_data, order.side)
            venue_order_id = VenueOrderId(order_id)
            nt_status = futu_order_status_to_nautilus(order_status_int)
            instrument_id = order.instrument_id
            instrument = self._instrument_for(instrument_id)
            updated = event_time_ns(order_data, instrument_id, 0, "update_")
            ts_event = updated or self._clock.timestamp_ns()
            reason = order_data.get("last_err_msg") or f"Futu order status {order_status_int}"

            self._replay_early_fills(order_id)
            previous = self._order_progress.get(order_id) or _OrderProgress()
            if order_status_int == FUTU_ORDER_STATUS_TIMEOUT:
                if not self._submission_confirmed(order):
                    self._schedule_confirmation(order, self._trd_market_for(order.instrument_id))
                return
            # A gateway's "submitting" or "cancelling" timestamp can be
            # finer than the subsequent broker decision. Keep the event time
            # for any cumulative fills, but order revisions by confirmed rows.
            revision = previous.updated if nt_status in (
                OrderStatus.INITIALIZED, OrderStatus.SUBMITTED, OrderStatus.PENDING_CANCEL,
            ) else max(previous.updated, updated)
            if order_status_int == FUTU_ORDER_STATUS_FILL_CANCELLED:
                # The order's old cumulative quantity is no longer authoritative.
                # Never book it as a new simulated trade on a bust.
                self._log.warning(f"OpenD reversed executions for order {order_id}, reconcile with the broker")
                order_data = dict(order_data, fill_qty=None)
                self._schedule_account_refresh()
            filled = order_data.get("fill_qty")
            total = order_data.get("qty")
            if not consistent_order_totals(order_status_int, total, filled):
                # A partial cancellation does not tell us how many units were
                # filled. A previous cumulative quantity is only a lower bound.
                if (
                    not order.is_closed and previous.terminal is None
                    and not (0 < updated < previous.updated)
                    and (not previous.terminal_seen or previous.missing_total)
                    and nt_status in (OrderStatus.PARTIALLY_FILLED, OrderStatus.FILLED,
                                      OrderStatus.PENDING_CANCEL, OrderStatus.CANCELED)
                ):
                    deferred = dict(data, order=data["order"].copy())
                    gap = _OrderProgress(
                        revision, previous.filled, None, previous.terms,
                        deferred, missing_total=True, superseded=previous.superseded,
                    )
                    if not previous.terminal_seen or gap.terminal_seen:
                        self._save_progress(order_id, gap)
                        if not previous.missing_total:
                            self._check_missing_fills(order, venue_order_id)
                self._log.warning(f"Inconsistent order and fill quantities for {order_id}")
                return
            if filled is None:
                filled = previous.filled
            if is_combo and filled != int(filled):
                raise ValueError("Invalid cumulative fill quantity")
            # The delayed execution engine may not have applied our last event
            # yet. Older terminal rows must not close a more advanced order.
            if filled < previous.filled or (0 < updated < previous.updated and filled <= previous.filled):
                return
            if previous.terminal is not None and not (previous.terminal == nt_status == OrderStatus.FILLED):
                return
            if previous.deferred and previous.terminal_seen and nt_status not in (
                OrderStatus.CANCELED, OrderStatus.FILLED, OrderStatus.REJECTED,
            ):
                # A working snapshot cannot reopen the canceled order. An
                # average for exactly the same total can complete its record.
                if (
                    not previous.missing_total and self._trd_env == FUTU_TRD_ENV_SIMULATE and filled == previous.filled
                    and order_data.get("fill_avg_price") is not None
                ):
                    deferred = previous.deferred
                    row = dict(deferred["order"], fill_avg_price=data["order"].get("fill_avg_price"))
                    self._handle_push_order(dict(deferred, order=row))
                return

            progress = _OrderProgress(
                revision, filled, terms=previous.terms, superseded=previous.superseded,
            )
            # A fill can be the first evidence of an amendment. The engine
            # must see the new quantity before any fill above the old size.
            if nt_status == OrderStatus.ACCEPTED or (
                order_id in self._pending_edits
                and nt_status in (OrderStatus.PARTIALLY_FILLED, OrderStatus.FILLED, OrderStatus.CANCELED)
            ):
                self._on_venue_accepted(
                    order, order_data, venue_order_id, instrument, ts_event, progress,
                    newer=0 < previous.updated < updated,
                )
            if nt_status in (OrderStatus.PARTIALLY_FILLED, OrderStatus.FILLED):
                self._accept_once(order, venue_order_id, ts_event)
            if order_data.get("fill_qty") and self._trd_env == FUTU_TRD_ENV_SIMULATE:
                limit = progress.terms[0] if progress.terms is not None else order.quantity
                if Decimal(str(filled)) > limit.as_decimal():
                    raise ValueError("Cumulative quantity exceeds the confirmed order size")
                self._apply_simulated_fill(order, venue_order_id, order_data, ts_event)
            if Decimal(str(filled)) > self._delivered(order, order_id) and not order.is_closed:
                # A cancellation terminal would prevent the engine from
                # applying a missing fill. Preserve the high-water mark and
                # allow the same revision with complete details to settle it.
                progress.deferred = dict(data, order=data["order"].copy())
                self._save_progress(order_id, progress)
                if previous.deferred is None or previous.filled < filled:
                    self._check_missing_fills(order, venue_order_id)
                return

            if nt_status == OrderStatus.REJECTED:
                if self._awaiting_acceptance(order) and order_id not in self._accepted:
                    self.generate_order_rejected(
                        strategy_id=order.strategy_id,
                        instrument_id=instrument_id,
                        client_order_id=order.client_order_id,
                        reason=str(reason),
                        ts_event=ts_event,
                    )
                elif not order.is_closed:
                    # Venue failed an already-working order: treat as cancel
                    self._log.warning(f"Order {order.client_order_id} failed at venue after acceptance: {reason}")
                    self.generate_order_canceled(
                        strategy_id=order.strategy_id,
                        instrument_id=instrument_id,
                        client_order_id=order.client_order_id,
                        venue_order_id=venue_order_id,
                        ts_event=ts_event,
                    )
            elif nt_status == OrderStatus.CANCELED:
                if not order.is_closed:
                    self.generate_order_canceled(
                        strategy_id=order.strategy_id,
                        instrument_id=instrument_id,
                        client_order_id=order.client_order_id,
                        venue_order_id=venue_order_id,
                        ts_event=ts_event,
                    )
            # SUBMITTED / PENDING_CANCEL / INITIALIZED: transient, nothing to emit

            terminal = nt_status if nt_status in (OrderStatus.FILLED, OrderStatus.CANCELED, OrderStatus.REJECTED) else None
            if terminal is not None:
                progress.terminal = terminal
                progress.superseded = ()
                self._pending_edits.pop(order_id, None)
                self._pending_cancels.pop(order_id, None)
            self._save_progress(order_id, progress)
            self._schedule_account_refresh()
        except Exception as e:
            self._log.error(f"Unexpected error in _handle_push_order: {e}")

    def _save_progress(self, key: str, progress: _OrderProgress) -> None:
        self._order_progress[key] = progress
        self._order_progress.move_to_end(key)
        if len(self._order_progress) > _SEEN_FILLS_MAX:
            self._order_progress.popitem(last=False)

    def _delivered(self, order: Order, key: str) -> Decimal:
        # Reconciliation may have updated the cache behind the adapter, or
        # the live execution queue may still hold the latest fill events.
        return max(order.filled_qty.as_decimal(), self._delivered_qty.get(key, Decimal(0)))

    def _check_missing_fills(self, order: Order, venue: VenueOrderId) -> None:
        if not self._acquired or venue in self._lookup_tasks:
            return
        env, account = self._trd_env, self._acc_id
        market = self._trd_market_for(order.instrument_id)

        def outstanding() -> _OrderProgress | None:
            progress = self._order_progress.get(venue.value)
            if (
                order.is_closed or progress is None or progress.deferred is None
                or (env, account) != (self._trd_env, self._acc_id) or market not in self._trd_market_auth_list
            ):
                return None
            return progress

        async def recover() -> None:
            try:
                for delay in _CONFIRMATION_DELAYS:
                    await asyncio.sleep(delay)
                    progress = outstanding()
                    if progress is None:
                        return
                    if self._recovering or not self._conn.is_connected:
                        continue
                    try:
                        session = self._query_session()
                        if progress.missing_total or env == FUTU_TRD_ENV_SIMULATE:
                            rows = await self._fetch_orders([market], verify=True)
                            self._check_query_session(session, market)
                            for row in rows:
                                if order_row_id(row) == venue.value and self._matches_order(order, row):
                                    self._handle_push_order({"acc_id": account, "trd_env": env, "order": row})
                        progress = outstanding()
                        if env == FUTU_TRD_ENV_REAL and progress is not None and not progress.missing_total:
                            fills = await self._query_trade_rows(session, market, fills=True, verify=True)
                            self._replay_early_fills(venue.value, fills)
                    except Exception as exc:
                        self._log.warning(f"Unable to recover fills for {venue}: {exc}")
                    if outstanding() is None:
                        return
                if progress := outstanding():
                    issue = FutuFillGap(
                        account_id=self.account_id_str, instrument_id=order.instrument_id,
                        client_order_id=order.client_order_id, venue_order_id=venue,
                        reported_qty=None if progress.missing_total else Decimal(str(progress.filled)),
                        delivered_qty=self._delivered(order, venue.value),
                        ts_event=progress.updated, ts_init=self._clock.timestamp_ns(),
                    )
                    self._log.error(f"Incomplete fills for {venue}, reconcile with OpenD")
                    self._msgbus.publish(topic=issue.TOPIC, msg=issue, external_pub=False)
            finally:
                self._lookup_tasks.pop(venue, None)

        self._lookup_tasks[venue] = self.create_task(recover())

    def _on_venue_accepted(
        self, order: Order, order_data: dict, venue_order_id: VenueOrderId, instrument,
        ts_event: int, progress: _OrderProgress, *, newer: bool,
    ) -> None:
        """A SUBMITTED status from Futu: initial acceptance or post-modify acknowledgement."""
        if self._awaiting_acceptance(order) and venue_order_id.value not in self._accepted:
            self._accept_once(order, venue_order_id, ts_event)
            if venue_order_id.value not in self._pending_edits:
                return

        pending = self._pending_edits.get(venue_order_id.value)
        if order.status == OrderStatus.PENDING_UPDATE and pending is None:
            return  # the engine has queued the request or its acknowledgement

        new_qty = make_qty(order_data["qty"], instrument)
        if new_qty <= 0:
            raise ValueError("Invalid order quantity")
        price = order_data.get("price")
        new_price = make_price(price, instrument) if price or (is_combo_row(order_data) and price is not None) else None
        new_trigger = make_price(order_data["aux_price"], instrument) if order_data.get("aux_price") else None
        if pending is not None:
            # A stale working order cannot acknowledge a different price or
            # quantity. Never fill missing fields from the local amendment.
            if pending.terms != (new_qty, new_price, new_trigger):
                return
        current = progress.current_terms(order)
        terms = (
            new_qty,
            new_price if new_price is not None and current[1] is not None else current[1],
            new_trigger if new_trigger is not None and current[2] is not None else current[2],
        )
        # The 2205 reply confirms the edit but has no broker timestamp. A
        # repeated 2208 must not undo it. A later revision or a matching
        # outstanding edit can deliberately return to the original terms.
        if pending is None and not newer and terms in progress.superseded:
            return
        if (pending is not None or terms != current) and not order.is_closed:
            self.generate_order_updated(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=venue_order_id,
                quantity=new_qty,
                price=terms[1],
                trigger_price=terms[2],
                ts_event=ts_event,
            )
        if pending is not None:
            self._pending_edits.pop(venue_order_id.value, None)
        progress.record_terms(current, terms)

    def _apply_simulated_fill(self, order: Order, venue_id: VenueOrderId, update: dict, ts: int) -> None:
        """OpenD sends cumulative executions, but no deal stream for simulated accounts."""
        if order.is_closed:
            return
        qty = Decimal(str(update["fill_qty"]))
        if update.get("fill_avg_price") is None:
            self._log.warning(f"Missing cumulative fill price for {venue_id}")
            return
        avg = Decimal(str(update["fill_avg_price"]))
        is_combo = is_combo_row(update)
        if not qty.is_finite() or not avg.is_finite() or (is_combo and qty != qty.to_integral_value()):
            self._log.warning(f"Invalid cumulative execution for {venue_id}")
            return
        key = venue_id.value
        prev_qty, prev_value = self._sim_totals.get(key, (Decimal(0), Decimal(0)))
        # Reconciliation may have populated the cache while disconnected.
        cached_qty = order.filled_qty.as_decimal()
        if cached_qty > prev_qty:
            prev_qty = cached_qty
            prev_value = cached_qty * Decimal(str(order.avg_px))
        if qty <= prev_qty:
            return
        if not is_combo and avg <= 0:
            self._log.warning(f"Unusable cumulative execution for {key}: qty={qty}, avg={avg}")
            return
        delta = qty - prev_qty
        value = qty * avg
        price = (value - prev_value) / delta
        if not is_combo and price <= 0:
            self._log.warning(f"Invalid incremental execution price for {key}")
            return
        self._emit_fill(order, venue_id, f"SIM-{key}-{qty.normalize():f}", float(delta), float(price), ts)
        self._sim_totals[key] = (qty, value)
        self._sim_totals.move_to_end(key)
        if len(self._sim_totals) > _SEEN_FILLS_MAX:
            self._sim_totals.popitem(last=False)

    def _emit_fill(
        self, order: Order, venue_id: VenueOrderId, fill_id: str, qty: float, price: float, ts: int,
    ) -> None:
        instrument = self._instrument_for(order.instrument_id)
        currency = instrument.quote_currency if instrument else qot_market_to_currency(
            instrument_id_to_futu_security(order.instrument_id)[0],
        )
        last_qty = make_qty(qty, instrument)
        last_px = make_price(price, instrument)
        if last_qty <= 0 or (last_px <= 0 and not isinstance(instrument, OptionSpread)):
            raise ValueError(f"Invalid quantity or price in fill {fill_id}")
        self._accept_once(order, venue_id, ts)
        delivered = self._delivered(order, venue_id.value) + last_qty.as_decimal()
        self.generate_order_filled(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=venue_id,
            venue_position_id=None,
            trade_id=fill_trade_id(fill_id),
            order_side=order.side,
            order_type=order.order_type,
            last_qty=last_qty,
            last_px=last_px,
            quote_currency=currency,
            commission=Money(0, currency),
            liquidity_side=LiquiditySide.NO_LIQUIDITY_SIDE,
            ts_event=ts,
        )
        self._delivered_qty[venue_id.value] = delivered
        self._delivered_qty.move_to_end(venue_id.value)
        if len(self._delivered_qty) > _SEEN_FILLS_MAX:
            self._delivered_qty.popitem(last=False)

    def _replay_early_fills(self, order_id: str, snapshot: list[dict] | None = None) -> None:
        """Merge buffered pushes with any confirmation snapshot before emitting a deal."""
        if not self._early_fills and not snapshot:
            return
        client_id = self._cache.client_order_id(VenueOrderId(order_id))
        order = self._cache.order(client_id) if client_id is not None else None
        if order is None:
            return
        latest: dict[str, dict] = {}

        def consider(fill: dict) -> None:
            oid, fid = fill_ids(fill)
            if oid != order_id or not fid or not self._matches_order(order, fill):
                return
            if fid not in latest or fill_revision(fill) > fill_revision(latest[fid]):
                latest[fid] = fill

        for row in snapshot or ():
            consider(row)
        now = monotonic()
        for key, (expires, data) in list(self._early_fills.items()):
            if expires <= now:
                del self._early_fills[key]
            elif key[0] == order_id:
                del self._early_fills[key]
                if data.get("acc_id") == self._acc_id and data.get("trd_env") == self._trd_env:
                    consider(data["fill"])
        for fill in latest.values():
            self._handle_push_fill({"acc_id": self._acc_id, "trd_env": self._trd_env, "fill": fill})

    def _handle_push_fill(self, data: dict) -> None:
        """Handle a deal (2218), which can precede both the reply and order push."""
        if data.get("trd_env") != self._trd_env or data.get("acc_id") != self._acc_id:
            return
        try:
            fill = data.get("fill") or {}
            order_id, fill_id = fill_ids(fill)
            if not order_id or not fill_id or order_id in self._sim_totals:
                return
            for market in (data.get("trd_market"), fill.get("trd_market")):
                if market and market not in self._trd_market_auth_list:
                    return
            version = fill_revision(fill)
            if fill.get("status") != FUTU_FILL_STATUS_CANCELLED:
                for value in (fill.get("qty"), fill.get("price")):
                    if isinstance(value, bool) or not isinstance(value, int | float) or not isfinite(value) or value <= 0:
                        self._log.warning(f"Invalid quantity or price in fill {fill_id}")
                        return

            venue_id = VenueOrderId(order_id)
            client_id = self._cache.client_order_id(venue_id)
            order = self._cache.order(client_id) if client_id is not None else None
            if order is not None and not self._matches_order(order, fill):
                self._log.error(f"Fill {fill_id} does not match order {order_id}")
                return
            if order is None:
                # An unrelated stock or side must not supersede a valid early
                # fill before the client order ID becomes known.
                key = (order_id, fill_id, fill["code"], fill.get("sec_market"), fill["trd_side"])
                now = monotonic()
                queued = self._early_fills.get(key)
                if queued is not None and queued[0] > now and version <= fill_revision(queued[1]["fill"]):
                    return
                self._early_fills[key] = (now + _EARLY_FILL_TTL, dict(data, fill=fill.copy()))
                self._early_fills.move_to_end(key)
                if len(self._early_fills) > _EARLY_FILL_LIMIT:
                    self._early_fills.popitem(last=False)
                return
            self._apply_live_fill(order, venue_id, fill_id, fill, version)
        except Exception as e:
            self._log.error(f"Unexpected error in _handle_push_fill: {e}")

    def _apply_live_fill(
        self, order: Order, venue_id: VenueOrderId, fill_id: str, fill: dict, version: tuple[int, int],
    ) -> None:
        """A revision is never an additional trade, even while the cache lags."""
        key = venue_id.value, fill_id
        previous = self._fill_versions.get(key)
        if previous is not None and version <= previous[0]:
            return
        trade_id = fill_trade_id(fill_id)
        booked = (previous is not None and previous[1]) or trade_id in order.trade_ids
        cancelled = fill.get("status") == FUTU_FILL_STATUS_CANCELLED
        changed = fill.get("status") == FUTU_FILL_STATUS_CHANGED
        if (previous is not None or booked) and not (changed or cancelled):
            return  # a plain replay cannot undo a cancellation or correction
        now = self._clock.timestamp_ns()
        created = event_time_ns(fill, order.instrument_id, now, "create_")
        if booked:
            revision = FutuFillRevision(
                account_id=self.account_id_str, instrument_id=order.instrument_id,
                client_order_id=order.client_order_id, venue_order_id=venue_id, trade_id=trade_id,
                status="CANCELLED" if cancelled else "CHANGED",
                quantity=None if cancelled else Decimal(str(fill["qty"])),
                price=None if cancelled else Decimal(str(fill["price"])),
                ts_event=event_time_ns(fill, order.instrument_id, created, "update_"), ts_init=now,
            )
            self._log.warning(f"Fill {fill_id} was {revision.status.lower()} after delivery, reconcile with OpenD")
            self._msgbus.publish(topic=revision.TOPIC, msg=revision, external_pub=False)
        elif not cancelled:
            self._emit_fill(order, venue_id, fill_id, fill["qty"], fill["price"], created)
            booked = True
        # Preserve a pre-delivery cancellation as well. Record only after
        # validation and event delivery so a failed attempt can be retried.
        self._fill_versions[key] = (version, booked)
        self._fill_versions.move_to_end(key)
        if len(self._fill_versions) > _SEEN_FILLS_MAX:
            self._fill_versions.popitem(last=False)
        if booked:
            self._schedule_account_refresh()
            progress = self._order_progress.get(venue_id.value)
            if (
                progress is not None and progress.deferred is not None and not progress.missing_total
                and self._delivered(order, venue_id.value) >= Decimal(str(progress.filled))
            ):
                self._handle_push_order(progress.deferred)

    # ------------------------------------------------------------------
    # Commands
    # ------------------------------------------------------------------

    async def _check_order_version(self, generation: int, timeout: float, *, combo: bool) -> None:
        # Resolve a boundary build before reserving a dispatch. The native client
        # caches the result on that socket and verifies it again at placement.
        minimum, required = FUTU_COMBO_ORDER_RELEASE if combo else FUTU_ORDER_SESSION_RELEASE
        feature = "Option combo" if combo else "Explicit US order session"
        try:
            version = self._client.server_version()
            if type(version) is int and version > minimum:
                return
            if type(version) is int and version == minimum:
                async with asyncio.timeout(timeout):
                    build = await asyncio.to_thread(self._client.get_server_build_no, **self._pin(generation))
                if type(build) is int and build >= required:
                    return
        except Exception:
            raise ValueError(f"Unable to verify OpenD support for {feature.lower()}") from None
        raise ValueError(f"{feature} requires OpenD {minimum // 100}.{minimum % 100}.{required} or newer")

    async def _write_trade[T](
        self, order: Order, market: int, method: Callable[..., T], *args: Any, change: _OrderChange | None = None,
        order_session: int | None = None,
    ) -> T:
        """Reserve one dispatch and never migrate an order to another session."""
        session = self._query_session()
        window = self._query_limit.command_window(session.account, change=change is not None)
        dispatched = False

        def prepare() -> Callable[[], T]:
            nonlocal dispatched
            self._check_dispatch(session, market, order, change)
            pin = self._pin(session.generation)
            if order_session is not None:
                pin["session"] = order_session
            dispatched = True
            return lambda: method(session.env, session.account, market, *args, **pin)

        try:
            timeout = self._config.request_timeout
            combo = change is None and is_spread_id(order.instrument_id)
            if order_session is not None or combo:
                self._check_dispatch(session, market, order, change)
                deadline = monotonic() + timeout
                await self._check_order_version(session.generation, timeout, combo=combo)
                timeout = deadline - monotonic()
                if timeout <= 0:
                    raise ValueError("OpenD order expired while verifying gateway support")
            return await window.dispatch(timeout, prepare)
        except ValueError as exc:
            if dispatched:
                raise
            raise _NotDispatched(str(exc)) from exc
        except asyncio.CancelledError:
            # Cancelling the caller does not cancel a socket write. Only an
            # already dispatched command can require a read-only lookup.
            if not self._confirmation_received(order, change):
                if (
                    dispatched and self._lifecycle == session.lifecycle and self._owns_order(order)
                    and (self._trd_env, self._acc_id) == (session.env, session.account)
                ):
                    self._schedule_confirmation(order, market, change, acknowledged=True)
                else:
                    if change is not None:
                        pending = self._pending_edits if change.terms is not None else self._pending_cancels
                        pending.pop(change.venue_id.value, None)
                    op: OrderOperation = "submit" if change is None else "modify" if change.terms is not None else "cancel"
                    if dispatched:
                        self._command_issue(order, op, "UNKNOWN")
                    else:
                        self._withdraw_unsent(order, op)
            raise

    def _check_dispatch(
        self, session: _QuerySession, market: int, order: Order, change: _OrderChange | None,
    ) -> None:
        if (
            session != self._query_session() or market not in session.markets
            or self._recovering or not self._owns_order(order)
            or (self._acquired and (self._restored_generation != session.generation or not self._conn.is_connected))
        ):
            raise _NotDispatched("Trading session changed before dispatch")
        if order.is_closed or self._confirmation_received(order, change):
            raise _NotDispatched("Order already resolved before dispatch")
        if change is None:
            return
        latest = self._order_progress.get(change.venue_id.value)
        if latest and latest.terminal_seen:
            raise _NotDispatched("Order already terminal at OpenD")
        if change.terms is not None:
            qty = change.terms[0]
            if qty <= order.filled_qty or (latest and qty.as_decimal() <= Decimal(str(latest.filled))):
                raise _NotDispatched("Order filled while waiting to amend")
            if change.venue_id.value in self._pending_cancels:
                raise _NotDispatched("Cancellation already pending")

    def _is_new_submission(self, order: Order) -> bool:
        key = order.client_order_id.value
        cached = self._cache.order(order.client_order_id)
        return (
            key not in self._submitting and key not in self._lookup_tasks and key not in self._submitted_ids
            and order.status in (OrderStatus.INITIALIZED, OrderStatus.RELEASED)
            and (cached is None or (cached.init_id == order.init_id and cached.status == order.status))
            and self._cache.venue_order_id(order.client_order_id) is None
        )

    async def _submit_order_list(self, command: SubmitOrderList) -> None:
        """Decline each new member. Splitting a list could remove its execution constraints."""
        reason = "OpenD adapter does not support SubmitOrderList or linked orders"
        for order in command.order_list.orders:
            if self._owns_order(order) and self._is_new_submission(order):
                self.generate_order_denied(
                    strategy_id=order.strategy_id,
                    instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id,
                    reason=reason,
                    ts_event=self._clock.timestamp_ns(),
                )

    async def _submit_order(self, command: Any) -> None:
        """Submit a new order."""
        order: Order = command.order
        if not self._command_targets(command, order):
            return
        key = order.client_order_id.value
        if not self._is_new_submission(order):
            self._log.warning(f"Ignoring repeated submission of {key}")
            return
        self._submitting.add(key)
        # The engine may still report INITIALIZED after we delivered a rejection
        # or exhausted the confirmation window for an ambiguous submission.
        self._submitted_ids[key] = None
        if len(self._submitted_ids) > _SEEN_FILLS_MAX:
            self._submitted_ids.popitem(last=False)
        ready = self._submission_ready[key] = asyncio.Event()
        try:
            await self._place_order(order)
        finally:
            ready.set()
            self._submission_ready.pop(key, None)
            self._submitting.discard(key)

    async def _place_order(self, order: Order) -> None:
        instrument_id = order.instrument_id
        instrument = self._instrument_for(instrument_id)
        is_combo = is_spread_id(instrument_id) or isinstance(instrument, OptionSpread)

        self.generate_order_submitted(
            strategy_id=order.strategy_id,
            instrument_id=instrument_id,
            client_order_id=order.client_order_id,
            ts_event=self._clock.timestamp_ns(),
        )

        try:
            trd_market = self._trd_market_for(instrument_id)
            if self._recovering or (
                self._acquired and (not self._conn.is_connected or self._conn.generation != self._restored_generation)
            ):
                raise ValueError("Trading session is recovering; new submissions are disabled")
            params = build_futu_order_params(order, self._config.fill_outside_rth, instrument=instrument)
            if client_order_id_from_remark(params["remark"]) != order.client_order_id:
                raise ValueError("Client order ID must fit the 64-byte remark and contain no whitespace")
            if self._trd_env == FUTU_TRD_ENV_SIMULATE and not is_combo:
                if order.order_type not in (OrderType.LIMIT, OrderType.MARKET):
                    raise ValueError("Simulated securities orders require LIMIT or MARKET")
                if order.time_in_force != TimeInForce.DAY:
                    raise ValueError("Simulated securities orders require DAY time-in-force")
            if self._trd_env == FUTU_TRD_ENV_SIMULATE and trd_market == FUTU_TRD_MARKET_US and (
                params["fill_outside_rth"] or params.get("session") not in (None, FUTU_ORDER_SESSIONS["RTH"])
            ):
                raise ValueError("US simulated orders do not support extended hours")
            if self._trd_env == FUTU_TRD_ENV_SIMULATE and self._sim_acc_type not in (
                None, 0, FUTU_SIM_ACC_TYPE_STOCK_AND_OPTION,
            ):
                option = is_combo or isinstance(instrument, OptionContract)
                needed = FUTU_SIM_ACC_TYPE_OPTION if option else FUTU_SIM_ACC_TYPE_STOCK
                if self._sim_acc_type != needed:
                    raise ValueError("Simulation account type does not match this security")
            if is_combo:
                if self._trd_env != FUTU_TRD_ENV_SIMULATE or trd_market != FUTU_TRD_MARKET_US:
                    raise ValueError("Option spreads require a US simulated account")
                if not isinstance(instrument, OptionSpread):
                    raise ValueError("Load the OptionSpread before submitting a combo")
                contracts = [self._instrument_for(leg) for leg, _ in instrument.legs()]
                validate_contracts(instrument_id, contracts)
                if instrument.underlying != contracts[0].underlying or instrument.multiplier != contracts[0].multiplier:
                    raise ValueError("Spread underlying or multiplier does not match its legs")
                if order.order_type != OrderType.LIMIT or order.time_in_force != TimeInForce.DAY:
                    raise ValueError("Option spreads require LIMIT and DAY")
                legs = combo_legs(instrument_id, order.side)
                price = net_price(params["price"], order.side)
        except ValueError as e:
            self._log.error(f"Cannot submit {order.client_order_id}: {e}")
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=instrument_id,
                client_order_id=order.client_order_id,
                reason=str(e),
                ts_event=self._clock.timestamp_ns(),
            )
            return

        try:
            if is_combo:
                result = await self._write_trade(
                    order, trd_market, self._client.place_combo_order, legs, params["qty"], price, params["remark"],
                )
            else:
                _, code = instrument_id_to_futu_security(instrument_id)
                result = await self._write_trade(
                    order, trd_market, self._client.place_order,
                    params["trd_side"],
                    params["order_type"],
                    code,
                    params["qty"],
                    params["price"],
                    VENUE_TO_FUTU_TRD_SEC_MARKET.get(instrument_id.venue),
                    params["remark"],
                    params["time_in_force"],
                    params["fill_outside_rth"],
                    params["aux_price"],
                    params["trail_type"],
                    params["trail_value"],
                    params["trail_spread"],
                    order_session=params.get("session"),
                )
        except Exception as e:
            if self._cache.venue_order_id(order.client_order_id) is not None:
                self._log.warning(f"Received a push for {order.client_order_id} before submission failed: {e}")
                if self._acquired and not self._submission_confirmed(order):
                    self._schedule_confirmation(order, trd_market)
                return
            if outcome_unknown(e):
                await self._resolve_uncertain_submit(order, trd_market, str(e))
                return
            self._log.error(f"Failed to submit order {order.client_order_id}: {e}")
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=instrument_id,
                client_order_id=order.client_order_id,
                reason=str(e),
                ts_event=self._clock.timestamp_ns(),
            )
            return

        order_id = venue_id_value((result or {}).get("order_id_ex" if is_combo else "order_id"))
        if order_id is None:
            await self._resolve_uncertain_submit(order, trd_market, "Missing venue order ID")
            return

        venue_order_id = VenueOrderId(order_id)
        # Index venue id -> client id so pushes (which may already have arrived
        # and been matched through `remark`) resolve the order.  ACCEPTED is
        # generated from the order push, the single source of truth.
        if not self._index_venue_id(order, venue_order_id):
            await self._resolve_uncertain_submit(order, trd_market, "Conflicting venue order ID")
            return
        self._replay_early_fills(order_id)
        if self._acquired and not self._submission_confirmed(order):
            self._schedule_confirmation(order, trd_market, acknowledged=True)
        self._log.info(f"Order submitted: {order.client_order_id} -> {venue_order_id}")

    def _submission_confirmed(self, order: Order) -> bool:
        """An assigned broker ID alone does not settle OpenD's TimeOut status."""
        if order.is_closed or order.status in (OrderStatus.ACCEPTED, OrderStatus.PARTIALLY_FILLED):
            return True
        venue = self._cache.venue_order_id(order.client_order_id)
        if venue is None:
            return False
        progress = self._order_progress.get(venue.value)
        return venue.value in self._accepted or (progress is not None and progress.terminal is not None)

    def _confirmation_received(self, order: Order, change: _OrderChange | None) -> bool:
        if change is None:
            return self._submission_confirmed(order)
        key = change.venue_id.value
        progress = self._order_progress.get(key)
        if order.is_closed or (progress is not None and progress.terminal is not None):
            self._pending_edits.pop(key, None)
            self._pending_cancels.pop(key, None)
            return True
        pending = self._pending_edits if change.terms is not None else self._pending_cancels
        return pending.get(key) is not change

    async def _lookup_confirmation(self, order: Order, market: int, change: _OrderChange | None = None) -> bool:
        if self._confirmation_received(order, change):
            return True
        key = order.client_order_id.value
        session = self._query_session()
        try:
            rows = await self._fetch_orders([market], verify=True)
            self._check_query_session(session, market)
            if self._confirmation_received(order, change):
                return True  # a push settled the request while the snapshot was in flight
            venue = change.venue_id if change is not None else self._cache.venue_order_id(order.client_order_id)
            matches = [
                row for row in rows
                if (order_row_id(row) == venue.value if venue is not None else row.get("remark") == key)
                and self._matches_order(order, row)
            ]
            if len(matches) != 1:
                return False
            row = matches[0]
            matched = order_row_id(row)
            if not matched or not self._index_venue_id(order, VenueOrderId(matched)):
                return False
            if row.get("order_status") == FUTU_ORDER_STATUS_TIMEOUT:
                self._replay_early_fills(matched)
                return self._confirmation_received(order, change)
            if session.env == FUTU_TRD_ENV_REAL and row.get("fill_qty"):
                # Replay confirmed deals before a terminal order status. Keep
                # the newest version even when an older snapshot arrived last.
                deals = await self._query_trade_rows(session, market, fills=True, verify=True)
                self._replay_early_fills(matched, deals)
                if change is not None and self._confirmation_received(order, change):
                    return True
            self._handle_push_order({"acc_id": session.account, "trd_env": session.env, "order": row})
            return self._confirmation_received(order, change)
        except Exception as exc:
            self._log.warning(f"Cannot verify {key}: {exc}")
            return False

    def _schedule_confirmation(
        self, order: Order, market: int, change: _OrderChange | None = None, *, acknowledged: bool = False,
    ) -> None:
        key = change or order.client_order_id.value
        if key in self._lookup_tasks:
            return
        env, account = self._trd_env, self._acc_id
        action = "submission"
        if change is not None:
            action = "amendment" if change.terms is not None else "cancellation"
        if not acknowledged:
            self._log.warning(f"OpenD {action} pending for {order.client_order_id}. Checking without resending.")

        async def retry() -> None:
            try:
                delays = _CONFIRMATION_DELAYS if change is None or acknowledged else (0.0, *_CONFIRMATION_DELAYS)
                for delay in delays:
                    await asyncio.sleep(delay)
                    # Each attempt may use a fresh connection, but never a different account.
                    if (env, account) != (self._trd_env, self._acc_id) or market not in self._trd_market_auth_list:
                        break
                    if await self._lookup_confirmation(order, market, change):
                        return
                self._log.error(f"Unresolved {action} for {order.client_order_id}, reconcile with OpenD")
                if (env, account) == (self._trd_env, self._acc_id) and not self._confirmation_received(order, change):
                    op: OrderOperation = "submit" if change is None else "modify" if change.terms is not None else "cancel"
                    self._command_issue(order, op, "UNKNOWN")
            finally:
                self._lookup_tasks.pop(key, None)
                if change is not None and change.terms is None and self._pending_cancels.get(change.venue_id.value) is change:
                    self._pending_cancels.pop(change.venue_id.value)

        self._lookup_tasks[key] = self.create_task(retry())

    async def _resolve_uncertain_submit(self, order: Order, market: int, reason: str) -> None:
        """Only query. The venue might already have accepted the original request."""
        self._log.warning(f"Submission outcome unknown for {order.client_order_id}: {reason}")
        session = self._query_session()
        try:
            if await self._lookup_confirmation(order, market):
                return
        finally:
            if (
                session.lifecycle == self._lifecycle and market in self._trd_market_auth_list
                and (session.env, session.account) == (self._trd_env, self._acc_id)
                and not self._submission_confirmed(order)
            ):
                # Even cancellation of the caller during the first lookup
                # cannot prove that the venue did not accept the order.
                self._schedule_confirmation(order, market)
            elif not self._submission_confirmed(order):
                self._command_issue(order, "submit", "UNKNOWN")

    async def _change_venue_id(self, order: Order, requested: VenueOrderId | None) -> VenueOrderId | None:
        """The submit reply may be indexed before an order push updates the order."""
        ready = self._submission_ready.get(order.client_order_id.value)
        if ready is not None and order.venue_order_id is None and self._cache.venue_order_id(order.client_order_id) is None:
            session = self._query_session()
            await asyncio.wait_for(ready.wait(), timeout=self._config.request_timeout)
            if session != self._query_session() or not self._owns_order(order):
                raise ValueError("Trading session changed before order acknowledgement")
        if order.is_closed:
            return None
        if self._recovering or (
            self._acquired and (not self._conn.is_connected or self._conn.generation != self._restored_generation)
        ):
            raise ValueError("Trading session is recovering")
        cached = self._cache.venue_order_id(order.client_order_id)
        venue_id = order.venue_order_id or cached
        if venue_id is None:
            raise ValueError("no venue_order_id")
        if (
            requested not in (None, venue_id)
            or cached not in (None, venue_id)
            or self._cache.client_order_id(venue_id) not in (None, order.client_order_id)
        ):
            raise ValueError("Conflicting venue order ID")
        if not is_spread_id(order.instrument_id):
            key = venue_id.value
            if not key.isascii() or not key.isdecimal() or key.startswith("0") or len(key) > 20 or int(key) >= 2**64:
                raise ValueError("Expected a positive numeric OpenD order ID")
        progress = self._order_progress.get(venue_id.value)
        if progress is not None and progress.deferred is not None and progress.terminal_seen:
            raise ValueError("Order already terminal at OpenD, fill reconciliation pending")
        return None if progress is not None and progress.terminal is not None else venue_id

    async def _modify_order(self, command: Any) -> None:
        """Modify an existing order."""
        order: Order | None = self._cache.order(command.client_order_id)
        if order is None:
            self._log.error(f"Cannot modify order: {command.client_order_id} not found in cache")
            return
        if order.is_closed or not self._command_targets(command, order):
            return

        # OrderPendingUpdate is applied by the strategy before the command is sent.
        change = None
        try:
            venue_order_id = await self._change_venue_id(order, command.venue_order_id)
            if venue_order_id is None:
                return
            if venue_order_id.value in self._pending_edits or venue_order_id.value in self._pending_cancels:
                self._log.warning(f"Previous change for {order.client_order_id} is still unconfirmed")
                self._command_issue(order, "modify", "NOT_SENT")
                return
            quantity = command.quantity if command.quantity is not None else order.quantity
            price = command.price if command.price is not None else (order.price if order.has_price else None)
            trigger_price = command.trigger_price if command.trigger_price is not None else (
                order.trigger_price if order.has_trigger_price else None
            )
            progress = self._order_progress.get(venue_order_id.value)
            if progress is not None and quantity.as_decimal() <= Decimal(str(progress.filled)):
                raise ValueError("Amended quantity must exceed the latest confirmed fill")
            combo = is_spread_id(order.instrument_id)
            wire_qty, wire_price, wire_trigger = wire_order_values(
                order.instrument_id, self._instrument_for(order.instrument_id), quantity, price, trigger_price,
                modifying=True,
            )
            if combo:
                if self._trd_env != FUTU_TRD_ENV_SIMULATE or trigger_price is not None or wire_price is None:
                    raise ValueError("Only simulated spread limit orders can be modified")
                if quantity <= order.filled_qty:
                    raise ValueError("Spread quantity must be a whole number above the filled quantity")
                wire_price = net_price(wire_price, order.side)
            else:
                if quantity <= order.filled_qty:
                    raise ValueError("Amended quantity must exceed the filled quantity")
                if command.price is not None and not order.has_price:
                    raise ValueError("Cannot add a price to this order type")
                if command.trigger_price is not None and not order.has_trigger_price:
                    raise ValueError("Cannot add a trigger to this order type")
            market = self._trd_market_for(order.instrument_id)
            if market == FUTU_TRD_MARKET_HKCC:
                raise ValueError("Stock Connect supports cancellation but not modification")
            change = _OrderChange(venue_order_id, market, (quantity, price, trigger_price))
            self._pending_edits[venue_order_id.value] = change
            if len(self._pending_edits) > _SEEN_FILLS_MAX:
                self._pending_edits.popitem(last=False)
            await self._write_trade(
                order, market, self._client.modify_order,
                venue_order_id.value if combo else int(venue_order_id.value),
                FUTU_MODIFY_ORDER_OP_NORMAL,
                wire_qty,
                wire_price,
                wire_trigger,
                change=change,
            )
        except asyncio.CancelledError:
            if change is None:
                self._withdraw_unsent(order, "modify")
            raise
        except Exception as e:
            if change is not None:
                if self._confirmation_received(order, change):
                    return
                if outcome_unknown(e):
                    self._schedule_confirmation(order, change.market, change)
                    return
                self._pending_edits.pop(change.venue_id.value, None)
            self._log.error(f"Failed to modify order {order.client_order_id}: {e}")
            if order.is_closed:
                return
            if order.status == OrderStatus.PENDING_UPDATE and order.venue_order_id is None:
                self._command_issue(order, "modify", "NOT_SENT" if change is None or isinstance(e, _NotDispatched) else "REJECTED")
                return
            self.generate_order_modify_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=order.venue_order_id or self._cache.venue_order_id(order.client_order_id),
                reason=str(e),
                ts_event=self._clock.timestamp_ns(),
            )
            return

        if self._confirmation_received(order, change):
            return
        del self._pending_edits[venue_order_id.value]
        progress = self._order_progress.get(venue_order_id.value) or _OrderProgress()
        before = progress.current_terms(order)
        self.generate_order_updated(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=venue_order_id,
            quantity=quantity,
            price=price,
            trigger_price=trigger_price,
            ts_event=self._clock.timestamp_ns(),
        )
        progress.record_terms(before, (quantity, price, trigger_price))
        self._save_progress(venue_order_id.value, progress)
        self._log.info(f"Order modified: {order.client_order_id} ({venue_order_id})")

    async def _cancel_order(self, command: Any) -> None:
        """Cancel an existing order."""
        order: Order | None = self._cache.order(command.client_order_id)
        if order is None:
            self._log.error(f"Cannot cancel order: {command.client_order_id} not found in cache")
            return
        if self._command_targets(command, order):
            await self._cancel_cached_order(order, command.venue_order_id)

    async def _cancel_cached_order(self, order: Order, requested: VenueOrderId | None) -> None:
        if order.is_closed:
            return

        # OrderPendingCancel is applied by the strategy before the command is sent.
        change = None
        try:
            venue_order_id = await self._change_venue_id(order, requested)
            if venue_order_id is None:
                return
            if venue_order_id.value in self._pending_cancels:
                self._log.warning(f"Cancellation of {order.client_order_id} is already pending")
                return
            combo = is_spread_id(order.instrument_id)
            if combo and self._trd_env != FUTU_TRD_ENV_SIMULATE:
                raise ValueError("Only simulated spread orders can be canceled")
            market = self._trd_market_for(order.instrument_id)
            change = _OrderChange(venue_order_id, market, None)
            self._pending_cancels[venue_order_id.value] = change
            await self._write_trade(
                order, market, self._client.modify_order,
                venue_order_id.value if combo else int(venue_order_id.value),
                FUTU_MODIFY_ORDER_OP_CANCEL,
                None,
                None,
                change=change,
            )
            if self._acquired and not self._confirmation_received(order, change):
                self._schedule_confirmation(order, market, change, acknowledged=True)
            self._log.info(f"Cancel requested: {order.client_order_id} ({venue_order_id})")
        except asyncio.CancelledError:
            if change is None:
                self._withdraw_unsent(order, "cancel")
            raise
        except Exception as e:
            if change is not None:
                if self._confirmation_received(order, change):
                    return
                if outcome_unknown(e):
                    self._schedule_confirmation(order, change.market, change)
                    return
            self._log.error(f"Failed to cancel order {order.client_order_id}: {e}")
            if order.is_closed:
                return
            if order.status == OrderStatus.PENDING_CANCEL and order.venue_order_id is None:
                # Before the first OrderAccepted, Nautilus cannot roll back
                # PENDING_CANCEL to SUBMITTED via OrderCancelRejected.
                self._command_issue(order, "cancel", "NOT_SENT" if change is None or isinstance(e, _NotDispatched) else "REJECTED")
                return
            self.generate_order_cancel_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=order.venue_order_id or self._cache.venue_order_id(order.client_order_id),
                reason=str(e),
                ts_event=self._clock.timestamp_ns(),
            )
        finally:
            if (
                change is not None and change not in self._lookup_tasks
                and self._pending_cancels.get(change.venue_id.value) is change
            ):
                self._pending_cancels.pop(change.venue_id.value)

    async def _cancel_all_orders(self, command: Any) -> None:
        """Cancel the strategy's open orders for the command's instrument (and side)."""
        side = getattr(command, "order_side", OrderSide.NO_ORDER_SIDE)
        open_orders = self._cache.orders_open(
            instrument_id=command.instrument_id,
            strategy_id=command.strategy_id,
            side=side,
        )
        cancelled = 0
        for order in open_orders:
            if order.is_closed or not self._command_targets(command, order):
                continue
            await self._cancel_cached_order(order, order.venue_order_id)
            cancelled += 1
        self._log.info(f"Cancel-all: requested cancel for {cancelled} orders on {command.instrument_id}")

    async def _batch_cancel_orders(self, command: Any) -> None:
        seen: set[ClientOrderId] = set()
        for cancel in command.cancels:
            order = self._cache.order(cancel.client_order_id)
            if order is None or cancel.client_order_id in seen:
                continue
            if self._command_targets(command, order) and self._command_targets(cancel, order):
                seen.add(cancel.client_order_id)
                await self._cancel_cached_order(order, cancel.venue_order_id)

    # ------------------------------------------------------------------
    # Reports
    # ------------------------------------------------------------------

    def _markets_for(self, instrument_id: InstrumentId | None) -> list[int]:
        if instrument_id is None:
            return list(dict.fromkeys(self._trd_market_auth_list))
        return [self._trd_market_for(instrument_id)]

    def _query_session(self) -> _QuerySession:
        return _QuerySession(
            self._trd_env, self._acc_id, frozenset(self._trd_market_auth_list), self._conn.generation,
            self._push_channel_id, self._lifecycle,
        )

    def _check_query_session(self, session: _QuerySession, market: int) -> None:
        if market not in session.markets or session != self._query_session() or not self._conn.is_connected:
            raise RuntimeError("Trading account, authorized markets or connection changed during query")

    async def _read_trade[T](
        self, session: _QuerySession, market: int, method: Callable[..., T], *args: Any, **kwargs: Any,
    ) -> T:
        """Guard both a delayed request (e.g. waiting for quota) and its response."""
        self._check_query_session(session, market)
        value = await asyncio.to_thread(method, session.env, session.account, market, *args, **kwargs)
        self._check_query_session(session, market)
        return value

    async def _current_rows(
        self, session: _QuerySession, market: int, endpoint: str, *, refresh_cache: bool, verify: bool = False,
    ) -> list[dict]:
        """Share in-flight full snapshots within one exact session and market."""
        method = getattr(self._client, endpoint)
        pin = self._pin(session.generation)
        # Automatic read-through is only for native clients which advertise
        # the refresh flag. Explicit user requests must not silently downgrade.
        if not refresh_cache and not (pin and (verify or self._recovering)):
            return await self._read_trade(session, market, method, **pin)

        async def read() -> list[dict]:
            await self._query_limit.acquire(session.account, endpoint)
            return await self._read_trade(session, market, method, refresh_cache=True, **pin)

        key = (session, market, endpoint)
        refresh = self._active_refreshes.get(key)
        if refresh is None or refresh.task.done():
            refresh = self._active_refreshes[key] = _ActiveRefresh(asyncio.create_task(read()))
        refresh.waiters += 1
        try:
            rows = await asyncio.shield(refresh.task)
            self._check_query_session(session, market)
            return rows
        finally:
            refresh.waiters -= 1
            if not refresh.waiters:
                if self._active_refreshes.get(key) is refresh:
                    del self._active_refreshes[key]
                if not refresh.task.done():
                    refresh.task.cancel()
                elif not refresh.task.cancelled():
                    refresh.task.exception()

    async def _query_trade_rows(
        self,
        session: _QuerySession,
        market: int,
        *,
        fills: bool,
        refresh_cache: bool = False,
        verify: bool = False,
        instrument_id: InstrumentId | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
    ) -> list[dict]:
        """Query current records plus any explicitly requested historical interval."""
        current = "get_order_fill_list" if fills else "get_order_list"
        rows: list[dict] = []
        if start is not None or end is not None:
            method = "get_history_order_fill_list" if fills else "get_history_order_list"
            codes = None
            if instrument_id is not None and not is_spread_id(instrument_id):
                codes = [instrument_id.symbol.value]
            for begin, finish in trade_history_windows(market, start, end, self._clock.utc_now()):
                await self._query_limit.acquire(session.account, method)
                batch = await self._read_trade(
                    session, market, getattr(self._client, method), begin_time=begin, end_time=finish, codes=codes,
                )
                rows.extend(batch)
        # Today's records may not be archived yet. Prefer current rows on an exact tie.
        active = await self._current_rows(session, market, current, refresh_cache=refresh_cache, verify=verify)
        return [*active, *rows]

    async def _fetch_orders(
        self,
        markets: list[int],
        *,
        refresh_cache: bool = False,
        verify: bool = False,
        instrument_id: InstrumentId | None = None,
        start: datetime | None = None,
        end: datetime | None = None,
    ) -> list[dict]:
        snapshots: dict[str, dict] = {}
        session = self._query_session()
        for market in markets:
            try:
                rows = await self._query_trade_rows(
                    session, market, fills=False, instrument_id=instrument_id, start=start, end=end,
                    refresh_cache=refresh_cache, verify=verify,
                )
            except ValueError:
                raise
            except Exception as e:
                raise RuntimeError(f"Failed to query market {market} orders") from e
            for row in rows:
                key = order_row_id(row)
                if key is None:
                    continue
                if is_combo_row(row) and (self._trd_env != FUTU_TRD_ENV_SIMULATE or not combo_ratios(row)):
                    continue
                existing = snapshots.get(key)
                if existing is None or order_progress(row) > order_progress(existing):
                    snapshots[key] = row
        return list(snapshots.values())

    def _report_rows(
        self, rows: list[dict], requested: ClientOrderId | None = None,
    ) -> Iterator[dict]:
        """Never assign two broker orders to the same client ID by remark.

        The execution engine prefers the report's client ID over its own
        venue index. Supply the bound ID even if a remark is absent or stale.
        Unclaimed manual orders are external and keep only their venue ID.
        """
        remarks = Counter(client_order_id_from_remark(row.get("remark")) for row in rows)
        for row in rows:
            key = order_row_id(row)
            if key is None:
                continue
            venue = VenueOrderId(key)
            indexed = self._cache.client_order_id(venue)
            hint = client_order_id_from_remark(row.get("remark"))
            if indexed is not None:
                yield dict(row, remark=indexed.value)
            elif hint is None or remarks[hint] > 1:
                yield dict(row, remark=None)
            elif self._cache.order(hint) is not None:
                if self._bound_order(venue, row) is not None:
                    yield row
            elif self._cache.venue_order_id(hint) in (None, venue):
                yield row if hint == requested else dict(row, remark=None)

    def _report_id(self, row: dict, requested: InstrumentId | None) -> InstrumentId | None:
        """Resolve the actual security before attaching price/quantity precision."""
        key = fill_ids(row)[0] if "fill_id" in row or "fill_id_ex" in row else order_row_id(row)
        if key:
            venue = VenueOrderId(key)
            cid = self._cache.client_order_id(venue) or client_order_id_from_remark(row.get("remark"))
            if cid is not None:
                if self._cache.client_id(cid) not in (None, self.id):
                    return None
                if self._cache.order(cid) is not None:
                    order = self._bound_order(venue, row)
                    if order is None or requested not in (None, order.instrument_id):
                        return None
                    return order.instrument_id
        if is_combo_row(row):
            if self._trd_env != FUTU_TRD_ENV_SIMULATE or not key:
                return None
            candidates = combo_candidates(row)
            if requested is not None:
                return requested if requested in candidates else None
            # No local order: do not guess a venue or invert an unknown spread.
            known = [iid for iid in candidates if isinstance(self._instrument_for(iid), OptionSpread)]
            return known[0] if len(known) == 1 else None
        ids = security_ids(sec_market_to_qot_market(row.get("sec_market")), row["code"])
        if requested is not None:
            return requested if requested in ids else None
        return next((iid for iid in ids if self._instrument_for(iid) is not None), ids[0])

    @staticmethod
    def _in_window(timestamp_ns: int, start: datetime | None, end: datetime | None) -> bool:
        return (
            (start is None or timestamp_ns >= dt_to_unix_nanos(start))
            and (end is None or 0 < timestamp_ns <= dt_to_unix_nanos(end))
        )

    async def generate_order_status_report(self, command) -> OrderStatusReport | None:
        """Generate an order status report for a specific order."""
        client_order_id = command.client_order_id
        venue_order_id = command.venue_order_id
        if client_order_id is not None:
            bound = self._cache.venue_order_id(client_order_id)
            if bound is not None and venue_order_id not in (None, bound):
                return None
            venue_order_id = venue_order_id or bound
        elif venue_order_id is None:
            return None

        orders = await self._fetch_orders(
            self._markets_for(command.instrument_id), refresh_cache=_refresh_requested(command),
        )
        ts_init = self._clock.timestamp_ns()
        for order_dict in self._report_rows(orders, client_order_id):
            if venue_order_id is not None and order_row_id(order_dict) != venue_order_id.value:
                continue
            if client_order_id is not None and client_order_id_from_remark(order_dict.get("remark")) != client_order_id:
                continue
            iid = self._report_id(order_dict, command.instrument_id)
            if iid is not None:
                return parse_futu_order_to_report(
                    order_dict, self.account_id_str, self._instrument_for(iid), ts_init, instrument_id=iid,
                )
        return None

    async def generate_order_status_reports(self, command) -> list[OrderStatusReport]:
        """Generate order status reports across the authorized markets."""
        open_only = bool(getattr(command, "open_only", False))
        start, end = trade_history_bounds(
            getattr(command, "start", None), getattr(command, "end", None), self._clock.utc_now(),
        )
        orders = await self._fetch_orders(
            self._markets_for(command.instrument_id),
            refresh_cache=_refresh_requested(command),
            instrument_id=command.instrument_id,
            start=None if open_only else start,
            end=None if open_only else end,
        )
        ts_init = self._clock.timestamp_ns()
        reports: list[OrderStatusReport] = []
        for order_dict in self._report_rows(orders):
            if open_only and order_dict.get("order_status") not in FUTU_ORDER_STATUS_ACTIVE:
                continue
            iid = self._report_id(order_dict, command.instrument_id)
            if iid is None:
                continue
            report = parse_futu_order_to_report(
                order_dict, self.account_id_str, self._instrument_for(iid), ts_init, instrument_id=iid,
            )
            if self._in_window(report.ts_last, start, end):
                reports.append(report)
        self._log.info(f"Generated {len(reports)} order status reports")
        return reports

    async def generate_fill_reports(self, command) -> list[FillReport]:
        """Generate fill reports across the authorized markets."""
        refresh_cache = _refresh_requested(command)
        if self._trd_env == FUTU_TRD_ENV_SIMULATE:
            # OpenD exposes only order totals in simulation. Nautilus reconciles
            # any missing quantity from the status report, never from fake deals.
            return []
        venue_order_id = command.venue_order_id
        start, end = trade_history_bounds(
            getattr(command, "start", None), getattr(command, "end", None), self._clock.utc_now(),
        )
        session = self._query_session()
        latest: dict[tuple[str, str], dict] = {}
        for market in self._markets_for(command.instrument_id):
            fills = await self._query_trade_rows(
                session, market, fills=True, instrument_id=command.instrument_id,
                start=start, end=end, refresh_cache=refresh_cache,
            )
            for row in fills:
                order_id, fill_id = fill_ids(row)
                if order_id is None or fill_id is None:
                    continue
                key = (order_id, fill_id)
                version = fill_revision(row)
                if key not in latest or version > fill_revision(latest[key]):
                    latest[key] = row

        ts_init = self._clock.timestamp_ns()
        reports: list[FillReport] = []
        for (order_id, _), row in latest.items():
            if row.get("status") == FUTU_FILL_STATUS_CANCELLED:
                continue
            if venue_order_id is not None and order_id != venue_order_id.value:
                continue
            iid = self._report_id(row, command.instrument_id)
            if iid is None:
                continue
            report = parse_futu_fill_to_report(
                row, self.account_id_str, self._instrument_for(iid),
                client_order_id=self._cache.client_order_id(VenueOrderId(order_id)), ts_init=ts_init, instrument_id=iid,
            )
            if self._in_window(report.ts_event, start, end):
                reports.append(report)
        self._log.info(f"Generated {len(reports)} fill reports")
        return reports

    async def query_order_fees(
        self,
        instrument_id: InstrumentId,
        venue_order_ids: Sequence[VenueOrderId],
        *,
        start: datetime | None = None,
        end: datetime | None = None,
    ) -> list[FutuOrderFeeReport]:
        """Look up broker fees on demand, once per distinct venue ID in request order.

        Supply time bounds to include historical orders. The bounds apply to
        the order's last update. No amount is inferred or assigned to fills.
        """
        if self._trd_env != FUTU_TRD_ENV_REAL:
            raise ValueError("OpenD order fees require a live trading account")
        if is_spread_id(instrument_id):
            raise ValueError("OpenD order fees are unavailable for simulated option spreads")
        ids: dict[str, VenueOrderId] = {}
        for vid in venue_order_ids:
            if not isinstance(vid, VenueOrderId) or venue_id_value(vid.value) is None:
                raise ValueError("Expected a valid VenueOrderId for each order")
            ids.setdefault(vid.value, vid)
        if not ids:
            return []
        market = self._trd_market_for(instrument_id)
        session = self._query_session()
        start, end = trade_history_bounds(start, end, self._clock.utc_now())
        orders = await self._query_trade_rows(
            session, market, fills=False, instrument_id=instrument_id, start=start, end=end,
        )
        # OpenD's fee endpoint accepts only server orderIDEx values. A numeric
        # VenueOrderId is not interchangeable with its extended ID.
        extended: dict[str, str] = {}
        owners: dict[str, str] = {}
        latest: dict[str, dict] = {}
        for row in orders:
            key = order_row_id(row)
            if key is None or key not in ids or self._report_id(row, instrument_id) != instrument_id:
                continue
            if key not in latest or order_progress(row) > order_progress(latest[key]):
                latest[key] = row
            ex = venue_id_value(row.get("order_id_ex"))
            if ex is None:
                continue
            if extended.setdefault(key, ex) != ex or owners.setdefault(ex, key) != key:
                raise ValueError("Conflicting OpenD fee order IDs")

        for key, order in latest.items():
            created = event_time_ns(order, instrument_id, 0, "create_")
            updated = event_time_ns(order, instrument_id, created, "update_")
            if not self._in_window(updated, start, end):
                extended.pop(key, None)

        results: dict[str, dict] = {}
        for batch in batched((extended[key] for key in ids if key in extended), 400):
            await self._query_limit.acquire(session.account, "get_order_fee")
            rows = await self._read_trade(session, market, self._client.get_order_fee, list(batch))
            expected = set(batch)
            for row in rows:
                ex_id = row.get("order_id_ex")
                if ex_id not in expected:
                    raise ValueError("Unexpected OpenD fee order ID")
                if results.setdefault(ex_id, row) != row:
                    raise ValueError("Conflicting OpenD fee responses")
        reports = []
        for key, vid in ids.items():
            server_id = extended.get(key)
            result = results.get(server_id) if server_id else None
            reports.append(fee_report(self.account_id_str, instrument_id, vid, server_id, result))
        return reports

    async def generate_position_status_reports(self, command) -> list[PositionStatusReport]:
        """Generate position status reports across the authorized markets."""
        ts_init = self._clock.timestamp_ns()
        reports: dict[InstrumentId, PositionStatusReport] = {}
        session = self._query_session()
        refresh_cache = _refresh_requested(command)

        for market in self._markets_for(command.instrument_id):
            positions = await self._current_rows(session, market, "get_position_list", refresh_cache=refresh_cache)
            for pos_dict in positions:
                iid = self._report_id(pos_dict, command.instrument_id)
                if iid is None:
                    continue
                instrument = self._instrument_for(iid)
                if instrument is None:
                    instrument = await self._load_position_instrument(pos_dict, iid)
                    self._check_query_session(session, market)
                    if instrument is not None:
                        self._cache.add_instrument(instrument)
                report = parse_futu_position_to_report(
                    pos_dict, self.account_id_str, instrument, ts_init, instrument_id=iid,
                )
                # Unified accounts can return the same net position on several
                # market routes. A partial or conflicting snapshot is not additive.
                previous = reports.get(iid)
                if previous is not None:
                    if (
                        previous.position_side != report.position_side or previous.quantity != report.quantity
                        or (previous.avg_px_open is not None and report.avg_px_open is not None
                            and previous.avg_px_open != report.avg_px_open)
                    ):
                        raise RuntimeError(f"Conflicting OpenD positions for {iid}, repeat reconciliation")
                    if report.avg_px_open is None:
                        continue
                reports[iid] = report
        self._log.info(f"Generated {len(reports)} position reports")
        return list(reports.values())

    async def _load_position_instrument(self, pos_dict: dict, instrument_id: InstrumentId):
        """Fetch missing metadata. Only the caller can validate the session before caching it."""
        qot_market = sec_market_to_qot_market(pos_dict.get("sec_market"))
        code = pos_dict["code"]
        try:
            static_info = await asyncio.to_thread(self._client.get_static_info, [(qot_market, code)])
            for info in static_info or []:
                inst = parse_futu_instrument(info, self._clock.timestamp_ns(), requested_id=instrument_id)
                if inst is not None:
                    return inst
        except Exception as e:
            self._log.warning(f"Auto-load instrument failed for {instrument_id}: {e}")
        return None
