"""Futu live data client for NautilusTrader."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from itertools import batched
from typing import Any
from zoneinfo import ZoneInfo

from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.core.data import Data
from nautilus_trader.core.datetime import dt_to_unix_nanos, unix_nanos_to_dt
from nautilus_trader.data.messages import RequestBars
from nautilus_trader.live.data_client import LiveMarketDataClient
from nautilus_trader.model.data import Bar, BarType, DataType, OrderBookDeltas, TradeTick
from nautilus_trader.model.enums import BarAggregation, BookType, MarketStatusAction
from nautilus_trader.model.identifiers import ClientId, InstrumentId, Venue
from nautilus_trader.model.instruments import FuturesContract, Instrument, OptionContract

from futu_opend_nt.common import (
    instrument_id_to_futu_security,
    is_cme_bitcoin_future,
    log_futu_notify,
    security_ids,
)
from futu_opend_nt.config import FutuDataClientConfig
from futu_opend_nt.connection import FutuConnectionManager, QuoteKey, settle_task
from futu_opend_nt.constants import (
    FUTU_EXTENDED_KL_RELEASE,
    FUTU_KL_TYPE_TO_SUB_TYPE,
    FUTU_KL_TYPES_SINCE_10_5,
    FUTU_PROTO_BASIC_QOT,
    FUTU_PROTO_KL,
    FUTU_PROTO_NOTIFY,
    FUTU_PROTO_ORDER_BOOK,
    FUTU_PROTO_TICKER,
    FUTU_QOT_MARKET_TO_TZ,
    FUTU_QOT_MARKET_US,
    FUTU_QUOTE_SESSION_RELEASE,
    FUTU_QUOTE_SESSIONS,
    FUTU_REHAB_TYPE_FORWARD,
    FUTU_SESSION_KL_TYPES,
    FUTU_SUB_TYPE_BASIC,
    FUTU_SUB_TYPE_ORDER_BOOK,
    FUTU_SUB_TYPE_TICKER,
    FUTU_SUB_TYPE_TO_KL_TYPE,
    FUTU_VENUE,
)
from futu_opend_nt.limits import RequestWindow
from futu_opend_nt.markets import (
    FutuBarUpdate,
    FutuDataRequestFailure,
    FutuMarketState,
    FutuTradingDay,
    RequestFailureReason,
    calendar_request,
    market_state_rows,
    requested_security,
    trading_days,
)
from futu_opend_nt.parsing.combo import is_spread_id, spread_legs
from futu_opend_nt.parsing.market_data import (
    HAS_OPTION_GREEKS,
    BarVolumeOutOfRange,
    bar_spec_duration_ns,
    bar_spec_to_futu_kl_type,
    parse_futu_bar,
    parse_futu_history,
    parse_futu_instrument_status,
    parse_futu_option_greeks,
    parse_futu_quote_tick,
    parse_futu_trade_tick,
    parse_order_book_depth,
    parse_order_book_to_quote_tick,
    parse_push_order_book,
)
from futu_opend_nt.providers import FutuInstrumentProvider
from futu_opend_nt.session import FutuSessionStatus, SessionMonitor

# Push protocols this client consumes
_DATA_PUSH_PROTOS = [FUTU_PROTO_ORDER_BOOK, FUTU_PROTO_TICKER, FUTU_PROTO_KL, FUTU_PROTO_BASIC_QOT, FUTU_PROTO_NOTIFY]

# Grace period after a bar's nominal close before it is flushed as complete
_BAR_FLUSH_GRACE_NS = 2 * 1_000_000_000

# OpenD can replay cached prints when the connection is restored. Keep this
# bounded per instrument and allow out-of-order backfills with unseen IDs.
_TICKER_WINDOW = 512

# Default history lookback when a bar request has no `start`
_DEFAULT_LOOKBACK = {
    BarAggregation.MINUTE: timedelta(days=30),
    BarAggregation.HOUR: timedelta(days=90),
    BarAggregation.DAY: timedelta(days=730),
    BarAggregation.WEEK: timedelta(days=3650),
    BarAggregation.MONTH: timedelta(days=7300),
    BarAggregation.YEAR: timedelta(days=7300),
}


class _UnsupportedQuoteFeature(ValueError):
    """The negotiated OpenD release predates a requested wire feature."""


@dataclass(slots=True)
class _InstrumentWatch:
    individual: bool = False
    venue: bool = False
    generation: int | None = None


class FutuLiveDataClient(LiveMarketDataClient):
    """Provides a data client for Futu OpenD.

    Quote ticks are derived from the level-1 of the order book stream
    (``SubType_OrderBook``), trade ticks from the ticker stream and bars from
    the K-line streams.  A single order book subscription is shared between
    quote-tick, L2 delta and depth snapshot consumers. Basic quotes are
    shared between instrument status, option Greeks and explicit fallback.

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
    instrument_provider : FutuInstrumentProvider
        The instrument provider.
    config : FutuDataClientConfig
        The data client configuration.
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
        instrument_provider: FutuInstrumentProvider,
        config: FutuDataClientConfig,
        connect_lock: asyncio.Lock | None = None,
        connection: FutuConnectionManager | None = None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId("FUTU"),
            venue=FUTU_VENUE,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=instrument_provider,
            config=config,
        )
        self._client = client
        self._session_monitor = SessionMonitor(msgbus, clock, self.id, "data")
        self._instrument_provider: FutuInstrumentProvider = instrument_provider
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
        self._connect_lock = connect_lock or asyncio.Lock()  # backwards compat

        self._instrument_watches: dict[InstrumentId, _InstrumentWatch] = {}
        self._instrument_lock = asyncio.Lock()
        self._instrument_task: asyncio.Task | None = None
        self._subscribed_quote_ticks: set[InstrumentId] = set()
        # Instruments whose quote ticks come from BasicQot because the order
        # book stream is not available (no depth quota, e.g. HK BMP accounts)
        self._quote_fallback_basic: set[InstrumentId] = set()
        self._greeks_ids: set[InstrumentId] = set()
        self._status_ids: set[InstrumentId] = set()
        self._last_status: dict[InstrumentId, MarketStatusAction] = {}
        self._subscribed_trade_ticks: set[InstrumentId] = set()
        self._recent_trades: dict[InstrumentId, OrderedDict[tuple[int, int], None]] = {}
        self._subscribed_order_books: dict[InstrumentId, int] = {}  # instrument -> depth
        self._depth_snapshots: dict[InstrumentId, int] = {}
        self._subscribed_bars: dict[tuple[InstrumentId, int], BarType] = {}  # (instrument, kl_type)
        self._partial_bars: dict[BarType, Bar] = {}
        self._last_emitted_bar_ts: dict[BarType, int] = {}
        self._book_sequence: dict[InstrumentId, int] = {}

        self._acquired = False
        self._restore_task: asyncio.Task | None = None
        self._stream_generation = -1
        self._active_streams: set[QuoteKey] = set()
        self._incompatible_streams: set[QuoteKey] = set()
        self._quote_owner: object | None = object()
        self._stream_lock = asyncio.Lock()
        self._push_task: asyncio.Task | None = None
        self._bar_flush_task: asyncio.Task | None = None
        self._push_channel_id: int | None = None
        self._restored_generation: int = -1
        self._use_async_push = hasattr(client, "poll_push_async")

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    @property
    def session_status(self) -> FutuSessionStatus | None:
        """Latest session transition, or None before the first connection attempt."""
        return self._session_monitor.last

    async def _connect(self) -> None:
        """Connect to Futu OpenD."""
        self._log.info("Connecting to Futu OpenD...")
        if self._acquired:
            return
        self._session_monitor.update("CONNECTING")
        try:
            created = await self._conn.acquire()
            self._acquired = True
            if self._quote_owner is None:
                self._quote_owner = object()
            self._log.info("Connected to Futu OpenD" if created else "Reusing existing Futu OpenD connection")

            generation = self._conn.generation
            await self._instrument_provider.initialize()
            if generation != self._conn.generation or not self._conn.is_connected:
                raise ConnectionError("OpenD connection changed while loading instruments")
            refreshing = set(self._instrument_watches)
            for iid in self._instrument_watches:
                if is_spread_id(iid):
                    refreshing.update(leg for leg, _ in spread_legs(iid))
            for instrument in self._instrument_provider.list_all():
                if instrument.id not in refreshing:
                    self._handle_data(instrument)

            if self._push_channel_id is None:
                self._push_channel_id = await self._conn.start_push(_DATA_PUSH_PROTOS)
            await self._restore_subscriptions()
            if generation != self._conn.generation or not self._conn.is_connected:
                raise ConnectionError("OpenD connection changed while initializing data streams")
            self._push_task = self.create_task(self._run_push_loop())
            self._bar_flush_task = self.create_task(self._run_bar_flush_loop())
            self._log.info(f"Push loop started (channel_id={self._push_channel_id})")
        except (Exception, asyncio.CancelledError) as e:
            if self._acquired:
                await self._disconnect()
            self._session_monitor.update("OFFLINE")
            self._log.error(f"Failed to connect to Futu OpenD: {e}")
            raise

    async def _disconnect(self) -> None:
        """Disconnect from Futu OpenD."""
        self._log.info("Disconnecting from Futu OpenD...")
        for attr in ("_push_task", "_bar_flush_task", "_restore_task", "_instrument_task"):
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
        self._partial_bars.clear()
        for watch in self._instrument_watches.values():
            if watch.generation is not None:
                watch.generation = -1
        self._session_monitor.update("OFFLINE")
        if not self._acquired:
            return
        self._acquired = False
        self._restored_generation = -1
        try:
            await settle_task(asyncio.create_task(self._release_streams()))
            self._log.info("Released Futu OpenD connection")
        except Exception as e:
            self._log.error(f"Error disconnecting: {e}")

    async def _release_streams(self) -> None:
        async with self._stream_lock:
            owner, self._quote_owner = self._quote_owner, None
            self._active_streams.clear()
            await self._conn.release(quote_owner=owner)

    async def _poll_push(self) -> dict | None:
        if self._use_async_push:
            return await self._client.poll_push_async(self._push_channel_id)
        return await asyncio.to_thread(self._client.poll_push, self._push_channel_id, 100)

    async def _run_push_loop(self) -> None:
        """Background loop that receives push messages and dispatches them."""
        self._log.debug("Push loop running")
        try:
            while True:
                try:
                    if not self._conn.is_connected:
                        raise ConnectionError("Disconnected from OpenD")
                    if self._conn.generation != self._restored_generation and (
                        self._restore_task is None or self._restore_task.done()
                    ):
                        self._session_monitor.update("RECOVERING")
                        self._restore_task = self.create_task(self._retry_subscriptions())
                    msg = await self._poll_push()
                except asyncio.CancelledError:
                    raise
                except ConnectionError as e:
                    self._partial_bars.clear()
                    self._session_monitor.update("RECOVERING" if self._config.reconnect else "OFFLINE")
                    self._log.warning(f"Futu OpenD connection lost: {e}")
                    await self._reconnect()
                    continue
                except Exception as e:
                    self._log.error(f"Push poll error: {e}")
                    await asyncio.sleep(0.5)
                    continue

                if msg is None:
                    continue
                self._dispatch_push(msg)
        except asyncio.CancelledError:
            self._log.debug("Push loop cancelled")

    def _dispatch_push(self, msg: dict) -> None:
        proto_id = msg["proto_id"]
        data = msg["data"]
        try:
            if proto_id != FUTU_PROTO_NOTIFY and (
                self._quote_owner is None or self._stream_generation != self._conn.generation
            ):
                return
            if proto_id == FUTU_PROTO_ORDER_BOOK:
                if self._owns_push(data, FUTU_SUB_TYPE_ORDER_BOOK):
                    self._handle_push_order_book(data)
            elif proto_id == FUTU_PROTO_TICKER:
                if self._owns_push(data, FUTU_SUB_TYPE_TICKER):
                    self._handle_push_ticker(data)
            elif proto_id == FUTU_PROTO_KL:
                sub_type = FUTU_KL_TYPE_TO_SUB_TYPE.get(data["kl_type"])
                if sub_type is not None and self._owns_push(data, sub_type):
                    self._handle_push_kl(data)
            elif proto_id == FUTU_PROTO_BASIC_QOT:
                self._handle_push_basic_qot(row for row in data if self._owns_push(row, FUTU_SUB_TYPE_BASIC))
            elif proto_id == FUTU_PROTO_NOTIFY:
                self._handle_push_notify(data)
        except Exception as e:
            self._log.error(f"Error handling push proto_id={proto_id}: {e}")

    def _owns_push(self, row: Any, sub_type: int) -> bool:
        # The Rust channel is per protocol. A shared socket can also carry
        # another client's securities and streams awaiting deferred removal.
        if not isinstance(row, dict):
            return False
        market, code = row.get("market"), row.get("code")
        return (
            type(market) is int
            and isinstance(code, str)
            and self._conn.owns_quote(self._quote_owner, (market, code, sub_type))
        )

    async def _reconnect(self) -> None:
        """Wait, then re-establish the shared connection (subscriptions are restored by the loop)."""
        if not self._config.reconnect:
            self._log.error("Reconnect disabled; data client will stay offline")
            await asyncio.sleep(self._config.reconnect_interval)
            return
        self._log.warning(f"Reconnecting in {self._config.reconnect_interval}s...")
        await asyncio.sleep(self._config.reconnect_interval)
        try:
            await self._conn.ensure_connected()
            self._log.info("Reconnected to Futu OpenD")
        except Exception as e:
            self._log.error(f"Reconnection failed: {e}")

    def _desired_streams(self) -> dict[tuple[int, str, int], InstrumentId]:
        """One physical stream can feed multiple aliases and consumers."""
        streams = {}

        def add(iid: InstrumentId, sub_type: int) -> None:
            streams[(*instrument_id_to_futu_security(iid), sub_type)] = iid

        for iid in self._subscribed_quote_ticks:
            add(iid, FUTU_SUB_TYPE_BASIC if iid in self._quote_fallback_basic else FUTU_SUB_TYPE_ORDER_BOOK)
        for iid in self._greeks_ids | self._status_ids:
            add(iid, FUTU_SUB_TYPE_BASIC)
        for iid in self._subscribed_order_books.keys() | self._depth_snapshots.keys():
            add(iid, FUTU_SUB_TYPE_ORDER_BOOK)
        for iid in self._subscribed_trade_ticks:
            add(iid, FUTU_SUB_TYPE_TICKER)
        for iid, kl_type in self._subscribed_bars:
            add(iid, FUTU_KL_TYPE_TO_SUB_TYPE[kl_type])
        return streams

    async def _retry_subscriptions(self) -> None:
        # Keep polling successful streams while failed ones back off.
        while self._conn.is_connected and self._restored_generation != self._conn.generation:
            await self._restore_subscriptions()
            if self._restored_generation != self._conn.generation:
                await asyncio.sleep(max(0.5, self._config.reconnect_interval))

    async def _restore_subscriptions(self) -> None:
        generation = self._conn.generation
        self._sync_stream_generation(generation)
        for key, iid in self._desired_streams().items():
            if generation != self._conn.generation:
                return
            if key not in self._incompatible_streams:
                await self._futu_subscribe(iid, key[2], True, restoring=True)
        if self._instrument_watches and generation == self._conn.generation:
            await self._refresh_instrument_watches()
        if generation != self._conn.generation:
            return
        wanted = self._desired_streams().keys()
        self._incompatible_streams.intersection_update(wanted)
        if not (wanted - self._active_streams - self._incompatible_streams):
            self._restored_generation = generation
            self._publish_stream_status(generation)
            self._log.info(f"Restored compatible subscriptions for generation {generation}")

    def _publish_stream_status(self, generation: int) -> None:
        if (
            not self._acquired or self._restored_generation != generation
            or self._conn.generation != generation or not self._conn.is_connected
        ):
            return
        unavailable = len(self._incompatible_streams)
        self._session_monitor.update("DEGRADED" if unavailable else "READY", generation, unavailable)

    def _sync_stream_generation(self, generation: int) -> None:
        if generation != self._stream_generation:
            self._active_streams.clear()
            self._incompatible_streams.clear()
            self._partial_bars.clear()
            self._stream_generation = generation

    # ------------------------------------------------------------------
    # Push handlers
    # ------------------------------------------------------------------

    def _instrument_for(self, instrument_id: InstrumentId):
        return self._cache.instrument(instrument_id)

    def _handle_push_basic_qot(self, data_list: Iterable[dict]) -> None:
        """Route each BasicQot only to its requested consumers."""
        if not (self._quote_fallback_basic or self._greeks_ids or self._status_ids):
            return
        ts_init = self._clock.timestamp_ns()
        for data in data_list:
            if not isinstance(data, dict) or not data.get("code") or not data.get("market"):
                continue
            for instrument_id in security_ids(data["market"], data["code"]):
                if instrument_id in self._status_ids:
                    status = parse_futu_instrument_status(data, instrument_id, ts_init, self._last_status.get(instrument_id))
                    if status is not None:
                        self._last_status[instrument_id] = status.action
                        self._handle_data(status)
                if instrument_id in self._greeks_ids:
                    greeks = parse_futu_option_greeks(data, instrument_id, ts_init)
                    if greeks is not None:
                        self._handle_data(greeks)
                if instrument_id in self._quote_fallback_basic and instrument_id in self._subscribed_quote_ticks:
                    try:
                        tick = parse_futu_quote_tick(data, instrument_id, ts_init, self._instrument_for(instrument_id))
                    except (ValueError, TypeError, OverflowError) as exc:
                        self._log.warning(f"Skipped invalid BasicQot for {instrument_id}: {exc}")
                        continue
                    self._handle_data(tick)

    def _handle_push_ticker(self, data: dict) -> None:
        """Handle ticker push (proto 3011)."""
        for iid in security_ids(data["market"], data["code"]):
            self._publish_ticker(data, iid)

    def _publish_ticker(self, data: dict, instrument_id: InstrumentId) -> None:
        if instrument_id not in self._subscribed_trade_ticks:
            return
        instrument = self._instrument_for(instrument_id)
        ts_init = self._clock.timestamp_ns()
        recent = self._recent_trades.setdefault(instrument_id, OrderedDict())
        for ticker in data.get("tickers", []):
            if not isinstance(ticker, dict):
                continue
            try:
                tick = parse_futu_trade_tick(ticker, instrument_id, ts_init, instrument)
            except (ValueError, TypeError, OverflowError) as exc:
                self._log.warning(f"Skipped invalid ticker for {instrument_id}: {exc}")
                continue
            if tick is None:
                continue
            key = _trade_key(ticker, tick)
            if key is not None and key in recent:
                continue
            self._handle_data(tick)
            if key is not None:
                recent[key] = None
                if len(recent) > _TICKER_WINDOW:
                    recent.popitem(last=False)

    def _handle_push_order_book(self, data: dict) -> None:
        """Handle order book push (proto 3013): L2 deltas and/or level-1 quote tick."""
        for iid in security_ids(data["market"], data["code"]):
            self._publish_order_book(data, iid)

    def _publish_order_book(self, data: dict, instrument_id: InstrumentId) -> None:
        if not self._book_needed(instrument_id):
            return
        instrument = self._instrument_for(instrument_id)
        ts_init = self._clock.timestamp_ns()

        if instrument_id in self._subscribed_quote_ticks and instrument_id not in self._quote_fallback_basic:
            tick = parse_order_book_to_quote_tick(data, instrument_id, ts_init, instrument)
            if tick is not None:
                self._handle_data(tick)

        depth = self._subscribed_order_books.get(instrument_id)
        snapshot_depth = self._depth_snapshots.get(instrument_id)
        if depth is None and snapshot_depth is None:
            return
        sequence = self._book_sequence.get(instrument_id, 0) + 1
        self._book_sequence[instrument_id] = sequence
        if depth is not None:
            deltas = parse_push_order_book(
                data, instrument_id, ts_init, instrument, depth=depth, sequence=sequence,
            )
            self._handle_data(deltas)
        if snapshot_depth is not None:
            self._handle_data(parse_order_book_depth(
                data, instrument_id, ts_init, instrument, depth=snapshot_depth, sequence=sequence,
            ))

    def _handle_push_kl(self, data: dict) -> None:
        """Handle K-line push (proto 3007).

        OpenD pushes the *current* bar on every update.  A bar is emitted as
        complete when a newer bar arrives (or the flush loop sees its window
        has closed); intermediate updates are emitted with ``is_revision``
        when ``handle_revised_bars`` is enabled.
        """
        for iid in security_ids(data["market"], data["code"]):
            self._publish_kl(data, iid)

    def _publish_kl(self, data: dict, instrument_id: InstrumentId) -> None:
        kl_type = data["kl_type"]
        bar_type = self._subscribed_bars.get((instrument_id, kl_type))
        if bar_type is None:
            return
        if data.get("rehab_type", FUTU_REHAB_TYPE_FORWARD) != self._config.rehab_type:
            self._log.warning(f"Ignoring {instrument_id} K-line with unexpected rehab_type={data.get('rehab_type')}")
            return

        instrument = self._instrument_for(instrument_id)
        ts_init = self._clock.timestamp_ns()
        for kl in data.get("kl_list", []):
            if not isinstance(kl, dict):
                continue
            try:
                bar = parse_futu_bar(kl, bar_type, instrument, ts_init=ts_init)
            except (ValueError, TypeError, OverflowError) as exc:
                self._log.warning(f"Skipped invalid K-line for {instrument_id}: {exc}")
                continue
            if bar is None or not bar.ts_event:
                continue
            self._on_bar_update(bar_type, bar)

    def _on_bar_update(self, bar_type: BarType, bar: Bar) -> None:
        last_emitted = self._last_emitted_bar_ts.get(bar_type, -1)
        if bar.ts_event <= last_emitted:
            return  # late update for a bar already emitted as complete

        partial = self._partial_bars.get(bar_type)
        if partial is not None:
            if bar.ts_event < partial.ts_event:
                return  # A replay must not replace a newer in-progress bar.
            if bar.ts_event > partial.ts_event:
                self._emit_complete_bar(bar_type, partial)
        self._partial_bars[bar_type] = bar

        if not (self._config.publish_bar_updates or self._config.handle_revised_bars):
            return
        revision = Bar(
            bar_type=bar_type, open=bar.open, high=bar.high, low=bar.low, close=bar.close,
            volume=bar.volume, ts_event=bar.ts_event, ts_init=bar.ts_init, is_revision=True,
        )
        if self._config.publish_bar_updates:
            # Under sequence validation, DataEngine may cache a revision as
            # a new bar and later append a second record for its final value.
            event = FutuBarUpdate(client_id=self.id, bar=revision)
            try:
                self._msgbus.publish(topic=event.TOPIC, msg=event, external_pub=False)
            except Exception:
                self._log.error("Failed to publish FutuBarUpdate to a local handler")
        if self._config.handle_revised_bars:
            self._handle_data(revision)

    def _emit_complete_bar(self, bar_type: BarType, bar: Bar) -> None:
        self._last_emitted_bar_ts[bar_type] = bar.ts_event
        self._handle_data(bar)

    async def _run_bar_flush_loop(self) -> None:
        """Emit partial bars whose window has closed even if no newer bar arrived."""
        try:
            while True:
                await asyncio.sleep(1.0)
                self._flush_completed_bars()
        except asyncio.CancelledError:
            pass

    def _flush_completed_bars(self) -> None:
        if not self._partial_bars:
            return
        if not self._conn.is_connected or self._stream_generation != self._conn.generation:
            # The gateway may have sent revisions while we were offline.
            self._partial_bars.clear()
            return
        now_ns = self._clock.timestamp_ns()
        for bar_type, bar in list(self._partial_bars.items()):
            if now_ns >= _bar_period_end_ns(bar_type, bar.ts_event) + _BAR_FLUSH_GRACE_NS:
                self._partial_bars.pop(bar_type, None)
                self._emit_complete_bar(bar_type, bar)

    def _handle_push_notify(self, data: dict) -> None:
        """Log OpenD gateway notifications (proto 1003)."""
        log_futu_notify(self._log, data)

    # ------------------------------------------------------------------
    # Subscriptions
    # ------------------------------------------------------------------

    def _supports_market_data(self, instrument_id: InstrumentId) -> bool:
        if is_spread_id(instrument_id):
            self._log.warning(f"No direct market data for {instrument_id}. Request the individual option legs.")
            return False
        market, code = instrument_id_to_futu_security(instrument_id)
        if not market:
            self._log.warning(f"Unsupported OpenD market for {instrument_id}")
            return False
        if is_cme_bitcoin_future(market, code) and not isinstance(self._instrument_for(instrument_id), FuturesContract):
            self._log.warning(f"Load the dated futures contract before requesting {instrument_id} data")
            return False
        return True

    async def _require_quote_version(self, release: tuple[int, int], feature: str) -> None:
        # Only the boundary minor needs a build lookup. Native clients cache
        # a successful lookup for the lifetime of this connection.
        getter = getattr(self._client, "server_version", None)
        version = getter() if callable(getter) else None
        minimum, build = release
        if type(version) is not int or version <= 0 or version > minimum:
            return  # Defer to OpenD for legacy transports without a handshake version.
        connected = f"{version // 100}.{version % 100}"
        if version == minimum:
            actual = await self._read_quote(
                self._client.get_server_build_no, expected_generation=self._conn.generation,
            )
            if type(actual) is not int or actual <= 0:
                # A failed lookup is retryable when restoring subscriptions.
                raise RuntimeError(f"Unable to verify OpenD build for {feature}")
            if actual >= build:
                return
            connected += f".{actual}"
        required = f"{minimum // 100}.{minimum % 100}.{build}"
        raise _UnsupportedQuoteFeature(f"{feature} requires OpenD {required} or later, connected to {connected}")

    async def _session_options(self, market: int, code: str, kl_type: int | None) -> dict[str, int]:
        if kl_type in FUTU_KL_TYPES_SINCE_10_5:
            await self._require_quote_version(FUTU_EXTENDED_KL_RELEASE, "10-minute and 2/3/4-hour K-lines")
        # A missing K-line type denotes the ticker stream, never level-1/depth.
        if market != FUTU_QOT_MARKET_US or is_cme_bitcoin_future(market, code):
            return {}
        if kl_type is not None and kl_type not in FUTU_SESSION_KL_TYPES:
            return {}
        session = FUTU_QUOTE_SESSIONS[self._config.us_session]
        if session:
            await self._require_quote_version(FUTU_QUOTE_SESSION_RELEASE, "US quote session selection")
        return {"session": session} if session else {}

    async def _subscription_options(self, market: int, code: str, sub_type: int) -> dict[str, int]:
        kl_type = FUTU_SUB_TYPE_TO_KL_TYPE.get(sub_type)
        if kl_type is None and sub_type != FUTU_SUB_TYPE_TICKER:
            return {}
        options = await self._session_options(market, code, kl_type)
        if kl_type is not None and self._config.rehab_type != FUTU_REHAB_TYPE_FORWARD:
            # With no regPushRehabTypeList OpenD uses forward adjustment.
            options["rehab_type"] = self._config.rehab_type
        return options

    async def _futu_subscribe(
        self, instrument_id: InstrumentId, sub_type: int, is_sub: bool, *, restoring: bool = False,
    ) -> bool:
        if is_sub and not self._supports_market_data(instrument_id):
            return False
        if not is_sub and is_spread_id(instrument_id):
            return False
        market, code = instrument_id_to_futu_security(instrument_id)
        key = (market, code, sub_type)
        # A cancelled to_thread call can still change the remote subscription.
        # Apply its reply to both local and shared state before releasing the lock.
        return await settle_task(asyncio.create_task(self._change_stream(instrument_id, key, is_sub, restoring)))

    async def _change_stream(
        self, instrument_id: InstrumentId, key: QuoteKey, is_sub: bool, restoring: bool,
    ) -> bool:
        market, code, sub_type = key
        async with self._stream_lock:
            if self._quote_owner is None:
                return True  # demand will be restored when this consumer reconnects
            generation = self._conn.generation
            self._sync_stream_generation(generation)
            if restoring and not self._wants_stream(market, code, sub_type):
                return True  # unsubscribed while waiting
            if not is_sub and key in self._incompatible_streams and not self._wants_stream(market, code, sub_type):
                self._incompatible_streams.discard(key)
                self._publish_stream_status(generation)
            if not is_sub and (key not in self._active_streams or self._wants_stream(market, code, sub_type)):
                return True  # already released or still shared by another consumer
            if is_sub and key in self._active_streams:
                return True
            try:
                options = await self._subscription_options(market, code, sub_type) if is_sub else None
                await self._conn.change_quote(self._quote_owner, generation, key, options)
            except Exception as e:
                if not is_sub:
                    self._active_streams.discard(key)  # the manager owns any retries
                if generation != self._conn.generation:
                    self._sync_stream_generation(self._conn.generation)
                    return True  # the new session restores current demand
                if restoring and isinstance(e, _UnsupportedQuoteFeature):
                    # Keep demand for a later upgrade, without retrying a
                    # permanent version mismatch on the current connection.
                    self._incompatible_streams.add(key)
                action = "subscribe" if is_sub else "unsubscribe"
                self._log.error(f"Failed to {action} sub_type={sub_type} for {instrument_id}: {e}")
                return False
            if generation != self._conn.generation:
                self._sync_stream_generation(self._conn.generation)
                return True
            if is_sub:
                self._active_streams.add(key)
            else:
                self._active_streams.discard(key)
            return True

    def _wants_stream(self, market: int, code: str, sub_type: int) -> bool:
        for iid in security_ids(market, code):
            if sub_type == FUTU_SUB_TYPE_ORDER_BOOK:
                if self._book_needed(iid):
                    return True
            elif sub_type == FUTU_SUB_TYPE_BASIC:
                if iid in self._quote_fallback_basic or iid in self._greeks_ids or iid in self._status_ids:
                    return True
            elif sub_type == FUTU_SUB_TYPE_TICKER:
                if iid in self._subscribed_trade_ticks:
                    return True
            elif any(
                (iid, kl_type) in self._subscribed_bars
                for kl_type, sub in FUTU_KL_TYPE_TO_SUB_TYPE.items() if sub == sub_type
            ):
                return True
        return False

    def _book_needed(self, instrument_id: InstrumentId) -> bool:
        wants_book_quotes = (
            instrument_id in self._subscribed_quote_ticks and instrument_id not in self._quote_fallback_basic
        )
        return wants_book_quotes or instrument_id in self._subscribed_order_books or instrument_id in self._depth_snapshots

    # The base client's bulk methods register every known ID across all
    # venues. Scope these commands before updating the native registry.
    def subscribe_instrument(self, command) -> None:
        """Fetch a definition now and once on each new OpenD connection."""
        self._watch_instruments([command.instrument_id], individual=True)

    def subscribe_instruments(self, command) -> None:
        """Watch only known definitions for this venue, without a market scan."""
        ids = (
            iid for iid in self._instrument_provider.get_all()
            if command.venue in (None, FUTU_VENUE, iid.venue)
        )
        self._watch_instruments(ids, individual=False)

    def _watch_instruments(self, ids: Iterable[InstrumentId], *, individual: bool) -> None:
        if not self._is_sync and not self._loop.is_running():
            self._log.error("Instrument subscriptions require the data client event loop")
            return
        added = False
        for iid in ids:
            watch = self._instrument_watches.get(iid)
            if watch is None:
                try:
                    if is_spread_id(iid):
                        spread_legs(iid)
                    else:
                        requested_security(iid)
                except ValueError as exc:
                    self._log.warning(f"Cannot subscribe to {iid}: {exc}")
                    continue
                watch = self._instrument_watches[iid] = _InstrumentWatch()
                self._add_subscription_instrument(iid)
                added = True
            if individual:
                watch.individual = True
            else:
                watch.venue = True
        if added and (self._instrument_task is None or self._instrument_task.done()):
            self._instrument_task = self.create_task(self._refresh_instrument_watches())

    def unsubscribe_instrument(self, command) -> None:
        iid = command.instrument_id
        if watch := self._instrument_watches.get(iid):
            watch.individual = False
            if not watch.venue:
                self._drop_instrument_watch(iid)

    def unsubscribe_instruments(self, command) -> None:
        # DataEngine can coalesce a later single-ID subscription into an
        # existing bulk one without sending another command to this client.
        topics = {sub.topic for sub in self._msgbus.subscriptions("data.instrument.*")}
        for iid, watch in list(self._instrument_watches.items()):
            if watch.venue and command.venue in (None, FUTU_VENUE, iid.venue):
                if f"data.instrument.{iid.venue}.*" in topics:
                    continue
                watch.venue = False
                if f"data.instrument.{iid.venue}.{iid.symbol}" in topics:
                    watch.individual = True
                if not watch.individual:
                    self._drop_instrument_watch(iid)

    def _drop_instrument_watch(self, iid: InstrumentId) -> None:
        self._instrument_watches.pop(iid)
        self._remove_subscription_instrument(iid)

    async def _refresh_instrument_watches(self) -> None:
        # Coalesce simultaneous commands. A removed and re-added ID gets a
        # distinct watch, so a late response cannot satisfy its new owner.
        async with self._instrument_lock:
            generation = self._conn.generation
            while generation == self._conn.generation:
                pending = {
                    iid: watch for iid, watch in self._instrument_watches.items()
                    if watch.generation != generation
                }
                if not pending:
                    return
                try:
                    fresh = await self._fresh_instruments(list(pending))
                except Exception as exc:
                    self._log.error(f"Failed to refresh instrument definitions: {exc}")
                    fresh = {}
                if generation != self._conn.generation or self._quote_owner is None:
                    return

                published: set[InstrumentId] = set()
                for iid, watch in pending.items():
                    if self._instrument_watches.get(iid) is not watch:
                        continue
                    if iid not in fresh and watch.generation is None:
                        self._drop_instrument_watch(iid)
                        continue
                    # Keep established watches on a failed reconnect refresh.
                    # A missing row should not stall unrelated quote streams.
                    watch.generation = generation
                    if iid not in fresh:
                        continue
                    legs = [leg for leg, _ in spread_legs(iid)] if is_spread_id(iid) else []
                    for key in [*legs, iid]:
                        if key not in published and self._instrument_watches.get(iid) is watch:
                            self._instrument_provider.add(fresh[key])
                            self._handle_data(fresh[key])
                            published.add(key)

    async def _subscribe_basic(self, instrument_id: InstrumentId, consumers: set[InstrumentId]) -> bool:
        # OpenD can push the initial snapshot before acknowledging the subscription.
        consumers.add(instrument_id)
        if await self._futu_subscribe(instrument_id, FUTU_SUB_TYPE_BASIC, True):
            return True
        consumers.discard(instrument_id)
        return False

    async def _unsubscribe_basic(self, instrument_id: InstrumentId, consumers: set[InstrumentId]) -> None:
        if instrument_id in consumers:
            consumers.remove(instrument_id)
            await self._futu_subscribe(instrument_id, FUTU_SUB_TYPE_BASIC, False)

    async def _subscribe_option_greeks(self, command) -> None:
        iid = getattr(command, "instrument_id", command)
        instrument = self._instrument_for(iid)
        if not HAS_OPTION_GREEKS:
            self._log.warning("This NautilusTrader version has no native OptionGreeks event")
            return
        if instrument is not None and not isinstance(instrument, OptionContract):
            self._log.warning(f"Option Greeks require an individual option contract: {iid}")
        elif await self._subscribe_basic(iid, self._greeks_ids):
            return
        self._remove_subscription_option_greeks(iid)

    async def _unsubscribe_option_greeks(self, command) -> None:
        await self._unsubscribe_basic(getattr(command, "instrument_id", command), self._greeks_ids)

    async def _subscribe_instrument_status(self, command) -> None:
        iid = getattr(command, "instrument_id", command)
        if not await self._subscribe_basic(iid, self._status_ids):
            self._last_status.pop(iid, None)
            self._remove_subscription_instrument_status(iid)

    async def _unsubscribe_instrument_status(self, command) -> None:
        iid = getattr(command, "instrument_id", command)
        self._last_status.pop(iid, None)
        await self._unsubscribe_basic(iid, self._status_ids)

    async def _subscribe_quote_ticks(self, command) -> None:
        """Subscribe to quote tick updates (level-1 of the order book stream).

        When the order book stream cannot be subscribed (no depth quota for
        the market), optionally fall back to BasicQot and synthesise bid/ask from the
        last price and spread, with a warning.
        """
        instrument_id = getattr(command, "instrument_id", command)
        if instrument_id in self._subscribed_quote_ticks:
            return
        self._subscribed_quote_ticks.add(instrument_id)
        if await self._futu_subscribe(instrument_id, FUTU_SUB_TYPE_ORDER_BOOK, True):
            self._log.info(f"Subscribed to quote ticks for {instrument_id}")
            return
        if instrument_id not in self._subscribed_quote_ticks:
            return
        if not is_spread_id(instrument_id):
            if not self._config.allow_synthetic_quotes:
                self._log.warning(f"No order book for {instrument_id}; synthetic quotes disabled")
            elif await self._subscribe_basic(instrument_id, self._quote_fallback_basic):
                self._log.warning(
                    f"Order book stream unavailable for {instrument_id}; quote ticks are synthesised "
                    "from BasicQot (last price and spread), sizes are day volume",
                )
                return
        self._subscribed_quote_ticks.discard(instrument_id)
        self._remove_subscription_quote_ticks(instrument_id)

    async def _subscribe_trade_ticks(self, command) -> None:
        """Subscribe to trade tick updates."""
        instrument_id = getattr(command, "instrument_id", command)
        self._subscribed_trade_ticks.add(instrument_id)
        if await self._futu_subscribe(instrument_id, FUTU_SUB_TYPE_TICKER, True):
            self._log.info(f"Subscribed to trade ticks for {instrument_id}")
            return
        self._subscribed_trade_ticks.discard(instrument_id)
        self._recent_trades.pop(instrument_id, None)
        self._remove_subscription_trade_ticks(instrument_id)

    async def _subscribe_order_book(self, command, consumers: dict[InstrumentId, int]) -> bool:
        instrument_id = getattr(command, "instrument_id", command)
        book_type = getattr(command, "book_type", BookType.L2_MBP)
        if book_type == BookType.L3_MBO:
            self._log.error(f"Futu provides L2 (price level) books only; cannot subscribe L3_MBO for {instrument_id}")
            return False
        depth = int(getattr(command, "depth", 0) or 0) or self._config.order_book_depth
        consumers[instrument_id] = depth
        if await self._futu_subscribe(instrument_id, FUTU_SUB_TYPE_ORDER_BOOK, True):
            return True
        consumers.pop(instrument_id, None)
        return False

    async def _subscribe_order_book_deltas(self, command) -> None:
        """Subscribe to order book updates."""
        if not await self._subscribe_order_book(command, self._subscribed_order_books):
            self._remove_subscription_order_book_deltas(getattr(command, "instrument_id", command))

    async def _subscribe_order_book_depth(self, command) -> None:
        if not await self._subscribe_order_book(command, self._depth_snapshots):
            iid = getattr(command, "instrument_id", command)
            if hasattr(self, "_remove_subscription_order_book_depth"):
                self._remove_subscription_order_book_depth(iid)
            else:
                self._remove_subscription_order_book_snapshots(iid)

    async def _subscribe_bars(self, command) -> None:
        """Subscribe to bar updates."""
        bar_type = getattr(command, "bar_type", command)
        instrument_id = bar_type.instrument_id
        kl_type = bar_spec_to_futu_kl_type(bar_type.spec)
        sub_type = FUTU_KL_TYPE_TO_SUB_TYPE.get(kl_type) if kl_type is not None else None
        if kl_type is None or sub_type is None:
            self._log.warning(f"Unsupported bar type: {bar_type.spec}")
            self._remove_subscription_bars(bar_type)
            return
        # The initial push may be read on the socket before the acknowledgment.
        self._subscribed_bars[(instrument_id, kl_type)] = bar_type
        if await self._futu_subscribe(instrument_id, sub_type, True):
            self._log.info(f"Subscribed to bars for {bar_type}")
            return
        self._subscribed_bars.pop((instrument_id, kl_type), None)
        self._partial_bars.pop(bar_type, None)
        self._remove_subscription_bars(bar_type)

    async def _unsubscribe_quote_ticks(self, command) -> None:
        """Unsubscribe from quote tick updates."""
        instrument_id = getattr(command, "instrument_id", command)
        self._subscribed_quote_ticks.discard(instrument_id)
        if instrument_id in self._quote_fallback_basic:
            self._quote_fallback_basic.discard(instrument_id)
            await self._futu_subscribe(instrument_id, FUTU_SUB_TYPE_BASIC, False)
            return
        if not self._book_needed(instrument_id):
            await self._futu_subscribe(instrument_id, FUTU_SUB_TYPE_ORDER_BOOK, False)

    async def _unsubscribe_trade_ticks(self, command) -> None:
        """Unsubscribe from trade tick updates."""
        instrument_id = getattr(command, "instrument_id", command)
        self._subscribed_trade_ticks.discard(instrument_id)
        self._recent_trades.pop(instrument_id, None)
        await self._futu_subscribe(instrument_id, FUTU_SUB_TYPE_TICKER, False)

    async def _unsubscribe_order_book(self, command, consumers: dict[InstrumentId, int]) -> None:
        instrument_id = getattr(command, "instrument_id", command)
        consumers.pop(instrument_id, None)
        if instrument_id not in self._subscribed_order_books and instrument_id not in self._depth_snapshots:
            self._book_sequence.pop(instrument_id, None)
        if not self._book_needed(instrument_id):
            await self._futu_subscribe(instrument_id, FUTU_SUB_TYPE_ORDER_BOOK, False)

    async def _unsubscribe_order_book_deltas(self, command) -> None:
        """Unsubscribe from order book updates."""
        await self._unsubscribe_order_book(command, self._subscribed_order_books)

    async def _unsubscribe_order_book_depth(self, command) -> None:
        await self._unsubscribe_order_book(command, self._depth_snapshots)

    # Nautilus 1.222 sends depth commands to these public methods but tracks
    # them through its snapshot subscription registry and async hooks.
    if not hasattr(LiveMarketDataClient, "_subscribe_order_book_depth"):
        subscribe_order_book_depth = LiveMarketDataClient.subscribe_order_book_snapshots
        unsubscribe_order_book_depth = LiveMarketDataClient.unsubscribe_order_book_snapshots

    _subscribe_order_book_snapshots = _subscribe_order_book_depth
    _unsubscribe_order_book_snapshots = _unsubscribe_order_book_depth

    async def _unsubscribe_bars(self, command) -> None:
        """Unsubscribe from bar updates."""
        bar_type = getattr(command, "bar_type", command)
        instrument_id = bar_type.instrument_id
        kl_type = bar_spec_to_futu_kl_type(bar_type.spec)
        sub_type = FUTU_KL_TYPE_TO_SUB_TYPE.get(kl_type) if kl_type is not None else None
        if kl_type is None or sub_type is None:
            return
        self._subscribed_bars.pop((instrument_id, kl_type), None)
        self._partial_bars.pop(bar_type, None)
        await self._futu_subscribe(instrument_id, sub_type, False)

    # ------------------------------------------------------------------
    # Requests
    # ------------------------------------------------------------------

    async def query_market_states(self, instrument_ids: Iterable[InstrumentId]) -> list[FutuMarketState]:
        """Query current OpenD market phases in input order without subscribing.

        Resolve aliases once per security. Keep repeated input IDs and reject
        incomplete replies or a reconnect during a multi-batch query.
        """
        requests = [(iid, requested_security(iid)) for iid in instrument_ids]
        if not requests:
            return []
        securities = dict.fromkeys(key for _, key in requests)
        session = self._check_quote_session()
        states = {}
        for batch in batched(securities, 400):
            self._check_quote_session(session)
            rows = await self._read_quote(self._client.get_market_state, list(batch), window=self._conn.market_state_limit)
            states.update(market_state_rows(rows, batch))
        return [FutuMarketState(iid, *states[key]) for iid, key in requests]

    async def query_trading_days(
        self,
        start: date,
        end: date,
        *,
        market: str | None = None,
        instrument_id: InstrumentId | None = None,
    ) -> list[FutuTradingDay]:
        """Query scheduled local trading days for one calendar or instrument.

        Both dates are inclusive. OpenD's calendar does not reflect unscheduled closures.
        """
        calendar, first, last, security = calendar_request(start, end, market, instrument_id)
        rows = await self._read_quote(
            self._client.request_trade_date, calendar, first, last, security, window=self._conn.trading_days_limit,
        )
        return trading_days(rows, start, end)

    def _check_quote_session(self, expected: tuple[int, object] | None = None) -> tuple[int, object]:
        # A peer may keep the same socket alive across this client's stop/start.
        if self._quote_owner is None or not self._conn.is_connected:
            raise ConnectionError("OpenD quote session ended during query")
        current = self._conn.generation, self._quote_owner
        if expected is not None and current != expected:
            raise ConnectionError("OpenD quote session changed during query")
        return current

    async def _read_quote[T](
        self, method: Callable[..., T], /, *args: Any, window: RequestWindow | None = None, **kwargs: Any,
    ) -> T:
        session = self._check_quote_session()
        if window is not None:
            await window.acquire()
            self._check_quote_session(session)
        result = await asyncio.to_thread(method, *args, **kwargs)
        self._check_quote_session(session)
        return result

    async def _request_forward_prices(self, request) -> None:
        # Complete the native option-chain bootstrap. OpenD does not provide
        # forward prices here, and an option's last price is not a forward.
        self._handle_forward_prices([], request.id, request.params)

    async def _fresh_instruments(self, ids: list[InstrumentId]) -> dict[InstrumentId, Instrument]:
        session = self._check_quote_session()
        instruments = await self._instrument_provider.fetch_ids_async(
            ids, ts_init=self._clock.timestamp_ns(), check_owner=lambda: self._check_quote_session(session),
        )
        self._check_quote_session(session)
        return {instrument.id: instrument for instrument in instruments}

    async def _request_instrument(self, request) -> None:
        """Complete the request even if OpenD has no matching instrument."""
        instrument_id = request.instrument_id
        instrument = None
        params = request.params
        try:
            fresh = await self._fresh_instruments([instrument_id])
            if fresh:
                if instrument_id not in fresh:
                    raise ValueError("OpenD returned incomplete or incompatible spread legs")
                if is_spread_id(instrument_id):
                    for leg_id, _ in spread_legs(instrument_id):
                        self._instrument_provider.add(fresh[leg_id])
                        self._handle_data(fresh[leg_id])
                self._instrument_provider.add(fresh[instrument_id])
                instrument = fresh[instrument_id]
        except Exception as e:
            self._log.error(f"Failed to request instrument {instrument_id}: {e}")
            params = self._error_params(request)
        if instrument is None:
            self._handle_data_response(
                DataType(Instrument, metadata={"instrument_id": instrument_id}), [],
                request.id, request.start, request.end, params,
            )
            return
        self._handle_instrument(instrument, request.id, request.start, request.end, params)

    async def _request_instruments(self, request) -> None:
        """Only return definitions from the current venue query."""
        venue: Venue = request.venue
        params = request.params
        try:
            session = self._check_quote_session()
            instruments = await self._instrument_provider.fetch_venue_async(
                venue, ts_init=self._clock.timestamp_ns(), check_owner=lambda: self._check_quote_session(session),
            )
            self._check_quote_session(session)
            for instrument in instruments:
                self._instrument_provider.add(instrument)
        except Exception as e:
            self._log.error(f"Failed to request instruments for {venue}: {e}")
            instruments, params = [], self._error_params(request)
        self._handle_instruments(venue, instruments, request.id, request.start, request.end, params)

    async def _request_quote_ticks(self, request) -> None:
        """A single current snapshot can satisfy a request only inside its time range."""
        iid = request.instrument_id
        params = request.params
        ticks = []
        if self._supports_market_data(iid):
            security = instrument_id_to_futu_security(iid)
            try:
                rows = await self._read_quote(
                    self._client.get_security_snapshot, [security], window=self._conn.snapshot_limit,
                )
                instrument = self._instrument_for(iid)
                ts_init = self._clock.timestamp_ns()
                if any((row["market"], row["code"]) != security for row in rows):
                    raise ValueError("OpenD returned a snapshot for another security")
                quotes = [
                    parse_futu_quote_tick(row, iid, ts_init, instrument) for row in rows
                    if (row.get("bid_price") and row.get("ask_price")) or self._config.allow_synthetic_quotes
                ]
                ticks = _in_time_range(quotes, request)
            except Exception as e:
                self._log.error(f"Failed to request quote ticks for {iid}: {e}")
                params = self._error_params(request)
        else:
            params = self._error_params(request, "unsupported")
        self._handle_quote_ticks(iid, ticks, request.id, request.start, request.end, params)

    async def _request_trade_ticks(self, request) -> None:
        """Request recent trades (OpenD returns at most 1,000 subscribed ticks)."""
        iid = request.instrument_id
        params = request.params
        ticks = []
        if self._supports_market_data(iid):
            market, code = instrument_id_to_futu_security(iid)
            limit = request.limit
            max_ret = min(1000, limit) if limit and limit > 0 else 100
            try:
                rows = await self._read_quote(self._client.get_ticker, market, code, max_ret)
                ts_init = self._clock.timestamp_ns()
                instrument = self._instrument_for(iid)
                # An explicit query must never consume or depend on the live replay window.
                seen = set()
                parsed = []
                for row in rows:
                    tick = parse_futu_trade_tick(row, iid, ts_init, instrument)
                    if tick is None:
                        continue
                    key = _trade_key(row, tick)
                    if key is not None:
                        if key in seen:
                            continue
                        seen.add(key)
                    parsed.append(tick)
                ticks = sorted(_in_time_range(parsed, request), key=lambda tick: tick.ts_event)
            except Exception as e:
                self._log.error(f"Failed to request trade ticks for {iid}: {e}")
                params = self._error_params(request)
        else:
            params = self._error_params(request, "unsupported")
        self._handle_trade_ticks(iid, ticks, request.id, request.start, request.end, params)

    async def _request_bars(self, request: RequestBars) -> None:
        """Request historical bars (paginated on the Rust side)."""
        bar_type = request.bar_type
        instrument_id = bar_type.instrument_id
        params = request.params
        bars = []
        kl_type = bar_spec_to_futu_kl_type(bar_type.spec)
        if kl_type is None or not self._supports_market_data(instrument_id):
            self._log.warning(f"Unsupported bar request: {bar_type}")
            params = self._error_params(request, "unsupported")
        else:
            market, code = instrument_id_to_futu_security(instrument_id)
            try:
                rehab_type = int((params or {}).get("rehab_type", self._config.rehab_type))
                limit = request.limit if request.limit and request.limit > 0 else None
                end = request.end or unix_nanos_to_dt(self._clock.timestamp_ns())
                start = request.start or (end - _DEFAULT_LOOKBACK.get(bar_type.spec.aggregation, timedelta(days=30)))
                intraday = bar_type.spec.aggregation in (BarAggregation.MINUTE, BarAggregation.HOUR)
                begin_str = _format_futu_time(start, market, intraday)
                end_str = _format_futu_time(end, market, intraday)
                result = await self._read_quote(
                    self._client.get_history_kl,
                    market, code, rehab_type, kl_type, begin_str, end_str, limit,
                    # Only the initial page counts. Rust follows all cursors.
                    window=self._conn.history_limit,
                    **(await self._session_options(market, code, kl_type)),
                )
                bars = parse_futu_history(
                    result, bar_type, self._instrument_for(instrument_id),
                    start_ns=dt_to_unix_nanos(request.start) if request.start is not None else None,
                    end_ns=dt_to_unix_nanos(request.end) if request.end is not None else None,
                )
                self._log.info(f"Received {len(bars)} bars from Futu for {bar_type} [{begin_str} .. {end_str}]")
            except _UnsupportedQuoteFeature as e:
                self._log.warning(f"Unsupported bar request for {bar_type}: {e}")
                params = self._error_params(request, "unsupported")
            except BarVolumeOutOfRange as e:
                self._log.error(f"Cannot represent {bar_type}: {e}")
                params = self._error_params(request, "volume_out_of_range")
            except Exception as e:
                self._log.error(f"Failed to request bars for {bar_type}: {e}")
                params = self._error_params(request)
        self._handle_bars(bar_type, bars, request.id, request.start, request.end, params)

    async def _request_order_book_depth(self, request) -> None:
        """Complete historical depth requests without substituting today's book."""
        self._log.warning("OpenD does not supply historical order book depth")
        self._handle_order_book_depths(
            request.instrument_id, [], request.id, request.start, request.end, self._error_params(request, "unsupported"),
        )

    async def _request_order_book_deltas(self, request) -> None:
        """Newer Nautilus versions can also request historical L2 deltas."""
        self._log.warning("OpenD does not supply historical order book deltas")
        self._respond_book(request, [], self._error_params(request, "unsupported"))

    def _respond_book(self, request, books: list[OrderBookDeltas], params: dict | None) -> None:
        data_type = DataType(OrderBookDeltas, metadata={"instrument_id": request.instrument_id})
        self._handle_data_response(data_type, books, request.id, request.start, request.end, params)

    async def _request_order_book_snapshot(self, request) -> None:
        """Request a one-off order book snapshot (Qot_GetOrderBook)."""
        iid = request.instrument_id
        params = request.params
        books = []
        if self._supports_market_data(iid):
            market, code = instrument_id_to_futu_security(iid)
            try:
                depth = int(request.limit or self._config.order_book_depth)
                data = await self._read_quote(self._client.get_order_book, market, code, depth)
                if (data["market"], data["code"]) != (market, code):
                    raise ValueError("OpenD returned an order book for another security")
                books = [parse_push_order_book(
                    data, iid, self._clock.timestamp_ns(), self._instrument_for(iid), depth=depth,
                )]
            except Exception as e:
                self._log.error(f"Failed to request order book snapshot for {iid}: {e}")
                params = self._error_params(request)
        else:
            params = self._error_params(request, "unsupported")
        self._respond_book(request, books, params)

    def _error_params(self, request: Any, reason: RequestFailureReason = "query_failed") -> dict:
        """Keep the error visible when the engine recombines child responses."""
        bar_type = getattr(request, "bar_type", None)
        iid = bar_type.instrument_id if bar_type is not None else getattr(request, "instrument_id", None)
        failure = FutuDataRequestFailure(
            client_id=self.id,
            request_id=request.id,
            correlation_id=getattr(request, "correlation_id", None) or request.id,
            request_type=type(request).__name__,
            reason=reason,
            venue=getattr(request, "venue", None) or (iid.venue if iid is not None else None),
            instrument_id=iid,
            bar_type=bar_type,
            ts_init=self._clock.timestamp_ns(),
        )
        try:
            self._msgbus.publish(topic=failure.TOPIC, msg=failure, external_pub=False)
        except Exception:
            # A faulty local listener must not strand a pending request.
            self._log.error("Failed to publish FutuDataRequestFailure to a local handler")
        return {**(request.params or {}), "futu_error": reason}


def _trade_key(row: dict, tick: TradeTick) -> tuple[int, int] | None:
    sequence = row.get("sequence")
    if not isinstance(sequence, int) or not sequence:
        return None
    # Receipt time changes on replay and cannot identify a print.
    return sequence, tick.ts_event if row.get("timestamp") or row.get("time") else 0


def _in_time_range[T: Data](rows: list[T], request: Any) -> list[T]:
    """OpenD can only filter to a local date or second, or return the latest snapshot."""
    start = dt_to_unix_nanos(request.start) if request.start is not None else None
    end = dt_to_unix_nanos(request.end) if request.end is not None else None
    return [
        row for row in rows
        if (start is None or row.ts_event >= start) and (end is None or row.ts_event <= end)
    ]


def _bar_period_end_ns(bar_type: BarType, ts_event: int) -> int:
    """Calendar periods roll at local midnight, independent of month length or DST."""
    spec = bar_type.spec
    unit = spec.aggregation
    if unit in (BarAggregation.MINUTE, BarAggregation.HOUR):
        return ts_event + bar_spec_duration_ns(spec)

    market, _ = instrument_id_to_futu_security(bar_type.instrument_id)
    zone = ZoneInfo(FUTU_QOT_MARKET_TO_TZ.get(market, "UTC"))
    local = datetime.fromtimestamp(ts_event // 1_000_000_000, zone)
    midnight = local.replace(hour=0, minute=0, second=0, microsecond=0)
    if unit == BarAggregation.DAY:
        boundary = midnight + timedelta(days=1)
    elif unit == BarAggregation.WEEK:
        boundary = midnight + timedelta(days=7 - midnight.weekday())
    elif unit == BarAggregation.MONTH:
        next_month = ((midnight.month - 1) // spec.step + 1) * spec.step
        boundary = midnight.replace(year=midnight.year + next_month // 12, month=next_month % 12 + 1, day=1)
    elif unit == BarAggregation.YEAR:
        boundary = midnight.replace(year=midnight.year + 1, month=1, day=1)
    else:
        raise ValueError(f"Unsupported bar type: {bar_type}")
    return int(boundary.timestamp()) * 1_000_000_000


def _format_futu_time(dt: datetime, market: int, intraday: bool) -> str:
    """Format a datetime for OpenD history requests in the market's local time."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    tz_name = FUTU_QOT_MARKET_TO_TZ.get(market)
    if tz_name:
        try:
            dt = dt.astimezone(ZoneInfo(tz_name))
        except Exception:
            dt = dt.astimezone(UTC)
    else:
        dt = dt.astimezone(UTC)
    return dt.strftime("%Y-%m-%d %H:%M:%S") if intraday else dt.strftime("%Y-%m-%d")
