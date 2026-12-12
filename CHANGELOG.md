# Changelog

## Unreleased

### 1.0.0rc1 · Verification branch

The candidate includes the 0.8 market data and 0.9 execution milestones below. The remaining gateway checks are tracked in the [readiness checklist](docs/1.0-readiness.md). This candidate has not been published to PyPI.

- Keep a higher-precision submission or cancellation notice from hiding a broker decision with a whole-second timestamp. Cover HK paper limits reported as absolute limits through amendment, reconnect and cancellation.
- Require explicit `DAY` validity and `LIMIT` or `MARKET` for ordinary paper securities orders. Reject ambiguous account identifiers and stop reconnect if a confirmed simulation account changes product type.
- Add experimental quote-only routing for dated CME BTC and MBT contracts. Get the fractional multiplier and price increment from contract details. Keep US equity sessions and securities orders separate.
- Add an opt-in, quote-only intraday verification script. Check new trades, changing book quotes, finalized one-minute bars, reconnection and subscription cleanup on an isolated connection.
- Preserve the 0.7.0 positional arguments of `FutuDataClientConfig`. The new `us_session` and `publish_bar_updates` options follow the existing fields.
- Check the OpenD build before requesting US quote sessions or newer bar periods on a boundary release. Require OpenD 10.7.6708 or newer for option combo orders. Report support for quote sessions, order sessions, combo orders and bar periods separately in `doctor`.
- Prevent a delayed copy of a pre-amendment order from reverting a confirmed edit. Allow a newer broker revision or an explicit matching amendment to restore earlier terms.
- Publish local `FutuSessionStatus` transitions separately for data and execution. Discard order pushes polled across a socket replacement. Verify the public example with a full `TradingNode`, including two reconnections and a missed fill, using a loopback gateway.
- Allow an explicit `FUTU_SESSION` on a US equity limit order with a compatible gateway. Keep quote settings and the legacy hours flag separate. Retain the returned session code on order pushes and queries.
- Expose the lazy top-level Python API to static type checkers and verify each exported object against the installed package.
- Make `examples/full_example.py --all` an offline node and order-mapping example. The separate market data example requests only a snapshot unless history or a timed subscription is selected.
- Validate transport, timing, depth and boolean settings at configuration time. Return an error when a network deadline exceeds the platform clock range.
- Recheck missing or contradictory cumulative quantities before applying a terminal push. A `FutuFillGap` with an unconfirmed total carries `reported_qty=None` and preserves the last confirmed delivery.
- Check native architectures, wheel records, source contents and dependencies before upload. Install each built wheel outside the checkout and restrict publication to version tags.

### 0.9.0 · Local verification build

This build includes the 0.8 market data work and the 0.9 execution changes. The public release baseline is 0.7.0. See [the acceptance record](docs/1.0-readiness.md) for the tested environments and remaining gateway checks.

- Reject order quantities and prices that would change in transit. Check simulation account products, trading sessions and the Stock Connect amendment restriction before dispatch. Retain fractional quantities on incoming reports.
- Reject ambiguous position sides, contradictory order totals, unknown order constraints and missing execution averages during reconciliation. Keep new submissions disabled until a complete reconnect snapshot is available.
- Add an explicit `doctor --paper-check HK|US` probe. Verify a unique simulated stock account across a reconnect, convert its balances and individual reports, and print counts without identifiers or amounts.
- Settle local pending order states on pre-dispatch task cancellation. Keep read-only confirmation active when a task is canceled during a write or the first lookup after a timeout.
- Refresh current orders, fills, balances and positions on native session recovery, and request fresh records when resolving a missing response. Coalesce concurrent report refreshes by session, endpoint and market. Report commands also accept a boolean `refresh_cache` parameter.
- Align order and fill reports with the cached venue ID, account, instrument and side. Treat ambiguous or non-ASCII manual remarks as untrusted. Validate identifiers before calling native constructors and shorten oversized trade IDs consistently across pushes and reports.
- Preserve the exact balance identity at each currency's precision, expose the basis for each free-cash amount in `AccountState.info`, and discard invalid cash or margin snapshots as a unit.
- Recover missing fill details before closing an order. Report persistent discrepancies through `FutuFillGap` and process confirmed size amendments before larger executions. Verify simulated orders, portfolio updates and reconnects with a native loopback server and the live execution engine.
- Pin trading commands to the original connection. Share placement and change limits per account in each event loop. Revalidate queued writes at worker startup and reject unsupported extended hours for US simulated orders.
- Check trade command and cached order ownership. Wait for a trusted venue ID on early changes, deduplicate concurrent cancels, and query when submission or cancellation acknowledgements are missing a status push. Surface unresolved commands on the local `FutuOrderCommandIssue` topic.
- Keep simulated sessions from calling the gateway-wide trade unlock endpoint. Validate environment and account identifiers at configuration time and redact unlock credentials from configuration representations and unlock errors.
- Add opt-in local `FutuBarUpdate` notifications for provisional K-lines. With `publish_bar_updates=True` and `handle_revised_bars=False`, only completed bars reach the data engine even when it validates data sequences. Keep the existing native revision mode available.
- Publish a local `FutuDataRequestFailure` before completing a failed market data request, including the parent correlation ID for grouped responses. Select the latest in-range K-line revision before converting volumes. Filter book and basic quote pushes by subscription owner.
- Distinguish OpenD timeout, disconnect and unknown return codes from definite order rejections, even with localized messages. Verify socket ownership before retiring a quote subscription whose acknowledgement was lost.
- Add a quote-only `doctor --check-reconnect` probe for fresh connections and stable instrument metadata. Display the local quantity maximum and version requirements for quote sessions and K-line periods.
- Check the negotiated OpenD version before requesting newer K-line periods or US quote sessions. Report oversized historical volume as `futu_error=volume_out_of_range` without clipping or returning partial data.
- Share rolling limits for quote snapshots, history, plate membership, option chains and expirations. Stop queued requests and listing pagination when the original session ends.
- Expose the existing trailing parameters of `PyFutuClient.modify_order` in the Python type stubs. Check public parameter names, calling conventions and defaults against the installed Rust extension.
- Reject late quotes, trades, books and bars after a reconnect or data-client restart. Surface missing response bodies. Instrument providers now propagate gateway failures for plates and option chains and stage combined loads before updating cached definitions.
- Support NautilusTrader instrument subscriptions with an initial static snapshot and refresh on reconnect. Scope bulk subscriptions to loaded instruments at the requested venue. Discard replies after unsubscription.
- Fetch instrument and venue responses from the current OpenD session. Reject incomplete stock-filter pages and stale spread legs, share listing limits, and route combined mainland results to their requested exchanges.
- Validate the trading environment, account, market and order identifiers in gateway replies. Resolve ambiguous modifications and cancellations through read-only order and deal queries, including early pushes and partial fills. Never resend the change automatically.
- Reject order constraints the adapter cannot preserve, including quote-denominated quantity, reduce-only, display size and unsupported trigger sources. Deny new members of `SubmitOrderList` locally without splitting brackets or linked orders.
- Handle NautilusTrader `QueryAccount` with account validation and optional `refresh_cache`. Serialize balance reads, share per-account query limits within the event loop, and follow up when a new fill arrives during a refresh.
- Discard stale balances and reconciliation results after connection or account changes, including changes during quota waits. Scope deal revisions to their order. Reconcile duplicate net positions across market routes and report conflicting snapshots.
- Require explicit success on all seven OpenD push types. Discard failed frames without exposing the gateway message or losing the next valid update.
- Treat OpenD order timeouts as pending. Check the broker ID or a unique matching client reference without resubmitting. Merge queued deals with recovery snapshots and suppress duplicate or stale order updates, rejections and cancellations.
- Reconcile out-of-order fill revisions before order mapping. Emit local `FutuFillRevision` notices for changes or cancellations after delivery. Reject failed trading push envelopes and prevent an older duplicate from reviving a cancelled deal.
- Decode high-precision volumes on order books, snapshots and basic quotes. Preserve fractional sizes and sub-tick prices in level-one quotes, depth and book updates. Ignore empty or invalid levels even when the legacy volume is positive.
- Preserve fractional positions, order quantities and execution prices across live events and reconciliation. Use exchange-local order and fill times when epoch fields are absent. Keep the reported average cost separate from diluted cost.
- Query per-security market phases and scheduled trading dates without subscribing. Preserve unknown state codes and half days, validate batch replies and enforce per-connection query limits. Add optional `doctor --market-state` and `--calendar` checks with redacted summaries.
- Share OpenD subscriptions across data clients and reject incompatible session settings. Retry failed removals on the original connection and release unused streams when a data client stops while execution stays connected.
- Suppress duplicate trade prints across reconnects while retaining previously unseen out-of-order prints. Preserve fractional market volumes, trade price precision and exchange-local timestamps in tick and bar data. Keep recent queries independent of live deduplication.
- Expose US quote sessions for live tickers and intraday bars through one hour. Apply K-line price adjustments consistently across pushes and history, including pagination and reconnect. Unregister pushes on unsubscribe.
- Accept the first trade or K-line push before subscription acknowledgment. Roll back failed Nautilus registrations and never finalize an incomplete bar after its OpenD session ends.
- Test installed wheels outside the checkout, lock the Rust dependency graph and check wheel ABIs, package contents and version tags before publishing.
- Clean up late connections and push registrations when startup is cancelled. Serialize the next connection attempt with any in-progress disconnect.
- Include writer contention and socket writes in the request deadline. Close a partially written connection and interrupt pending reads on explicit disconnect. A slow reply alone leaves the transport available.
- Preserve push order across protocols on each consumer. Release stopped consumers independently and discard stale queues on reconnect. End the session on queue overflow so recovery can reconcile execution state.
- Correct encrypted OpenD framing. Use RSA for InitConnect, AES-CBC for subsequent packets and the plaintext checksum required by the protocol. Refuse plaintext fallback when a key is configured. Share connections only for matching transport settings on the same event loop.
- Map native 3- and 10-minute, 2- to 4-hour, quarterly and yearly OpenD bars. Use market-local calendar boundaries, protect in-progress bars from stale updates and accept only LAST price bars.
- Complete failed or unsupported market data requests once. Preserve order book timestamps, filter by event time and reject mismatched securities, missing payloads and incomplete history pagination.
- Replace the old connection script with read-only diagnostics. Use `doctor --quotes-only` to skip account access and `--instrument CODE.VENUE` to verify metadata and a snapshot.
- Expose on-demand order fees for live accounts with typed totals and line items, batched server ID lookup and explicit missing values. Keep order totals separate from fill commissions.
- Reconcile time-bounded orders and live fills against OpenD history and current snapshots. Deduplicate overlapping results, apply fill corrections and cancellations, and reject missing or misrouted account responses.
- Add standard CPython 3.14 builds and keep 3.12 and 3.13. Test the minimum NautilusTrader 1.222.0 separately and constrain the adapter to the 1.x API.
- **Migration reminder** The former `nautilus-futu` distribution has been removed from PyPI. Install `futu-opend-nt`, use `futu_opend_nt` imports and refresh dependency locks. See the [migration guide](https://github.com/loadstarCN/futu-opend-nt#迁移说明).
- Preserve OpenD option statistics on basic quotes, pushes and snapshots. Route native Greeks and instrument status events, share BasicQot subscriptions, and support cached option chains on compatible NautilusTrader builds.
- Preserve the requested US venue and option metadata. Expose expiry dates and pass optional chain filters through to OpenD.
- Add the read-only `futu-opend-nt doctor` command with redacted login, subscription quota and paper account checks. Bound connection and handshake waits.
- Release shared streams once during concurrent unsubscribe. Align bid/ask precision for quotes received before the instrument is cached.
- Publish native ten-level book snapshots with per-level order counts on NautilusTrader 1.222 and 1.231. Quote, depth and L2 delta subscriptions share the same OpenD order book.

## 0.7.0 (2026-12-12)

- Add native 2–4 leg US option spreads for simulated accounts using OpenD protocol 2227 (#1). Load the constituent contracts and submit one DAY limit order per spread.
- Use extended order IDs for combo queries, pushes, changes and cancellations. Preserve signed net prices and deduplicate cumulative simulated fills. Request market data on the individual contracts.
- Use the cached venue ID for changes and cancellations before the first order push. Ignore late modification replies after the order has been filled.
- Combo execution has been tested against a local protocol server. The sell-side net price convention still needs confirmation on an OpenD simulation account.
- Keep an early order push authoritative when a later acknowledgment conflicts. Reject conflicting venue ID mappings.
- Align the checked-in order book and historical bar pagination schemas with the existing Rust bindings so they can be regenerated.

## 0.6.1 (2026-12-12)

- Derive simulated executions from cumulative order updates. Buffer early real fills and deduplicate only after successful emission.
- Check uncertain submissions against OpenD without resending. Reject ambiguous accounts, unauthorized routes and client IDs that cannot round-trip through the broker remark.
- Require confirmed initial balances, preserve the reported margin currency and release shared connections on setup failure.
- Retry failed market data subscriptions and reconcile execution state before resuming new submissions after reconnect.
- Filter order and fill reports by instrument and time. Preserve explicit NASDAQ instrument IDs across loading, subscriptions and reports.
- **Behavior change** — synthetic quotes require `allow_synthetic_quotes=True`. Updated HKEX minimum spreads and added separate standard ETP and structured product tables.
- Pass the market's settlement currency to OpenD when querying funds so multi-currency accounts can report balances (#2).
- Send loaded instruments to the NautilusTrader DataEngine on connection so strategies can find them in the cache (#3).

## 0.6.0 (2026-12-12)

- Renamed the repository, Python distribution and Rust crate from `nautilus-futu` to `futu-opend-nt`.
- **Breaking change** — replace `nautilus_futu` with `futu_opend_nt` in imports and configuration paths. The default OpenD client ID also changed to `futu_opend_nt`.
- See the [migration guide](README.md#迁移说明) for installation and upgrade steps.

## 0.5.1 (2026-09-12)

Second review round after 0.5.0.

### Fixed

- Encrypted transport: AES is only enabled when OpenD actually answered the RSA
  handshake; an RSA-configured client talking to a plaintext OpenD now stays in
  plaintext instead of sending AES-encrypted requests it cannot answer.
- Account refresh failures no longer publish a zero balance (which made the risk
  engine deny every order); the last known state is kept. The initial connect
  still registers the account with zeros when the funds query fails.
- `FutuConnectionManager.acquire()` no longer counts a consumer when the connect
  fails, so `release()` tears the link down correctly afterwards.
- Account discovery treats a missing `acc_status` as active instead of skipping
  the account and falling back to the first one.
- Rejection reasons no longer fall back to the `remark` (which holds the client
  order id); the Futu status is reported instead.
- A venue acknowledgement arriving while a modify is pending no longer emits a
  duplicate `OrderUpdated`.
- `fillOutsideRTH` is only sent for US orders.
- `PyFutuClient.connect()` is serialised with a lock (GIL released), so concurrent
  callers can never open two sockets; "not connected" and "disconnected" both
  raise `ConnectionError` from `poll_push` so polling loops reconnect uniformly.

### Added

- Quote-tick fallback: when the order book stream cannot be subscribed (no depth
  quota, e.g. HK BMP accounts) the client subscribes BasicQot and synthesises
  bid/ask from last price and spread, with a warning.
- Gateway notifications (1003) are logged by whichever client opened the
  connection, so an execution-only setup still reports them.

## 0.5.0 (2026-09-12)

### Fixed (critical)

- **Order pushes never matched local orders.** The execution client looked orders
  up with `Cache.order(venue_order_id=...)`, which does not exist in NautilusTrader,
  so no `OrderAccepted`/`OrderFilled`/`OrderCanceled` events were ever generated.
  Orders are now indexed with `Cache.add_venue_order_id` after `place_order` and
  resolved from pushes through the cache or through the Futu `remark` field, which
  now carries the `client_order_id` (also enabling reconciliation by client ID).
- **Routing.** `FutuDataClientConfig`/`FutuExecClientConfig` now default to
  `RoutingConfig(venues={HKEX, NYSE, NASDAQ, SSE, SZSE, SGX})`, so instruments such as
  `00700.HKEX` reach the FUTU clients without extra configuration. The execution
  client registers the FUTU account as the account for every venue
  (`set_specific_venue`) instead of inserting zero-balance alias accounts.
- **Disconnect detection.** The Rust client exposes a live connection flag; `poll_push`
  raises `ConnectionError` (instead of returning `None` forever) when the link dies,
  and push channels survive reconnects. Data and execution clients share one
  reference-counted `FutuConnectionManager`, detect reconnects triggered by the other
  client through a connection *generation* counter and restore their own subscriptions.
- **`cancel_all_orders`** now cancels only the strategy's open orders for the command's
  instrument and side, instead of every order in the account across all markets.
- **Quote ticks** are built from the level-1 of the order book stream (real bid/ask)
  instead of `cur_price + price_spread`, whose float arithmetic could exceed Nautilus'
  precision limit and drop ticks. Prices/quantities use the cached instrument precision.

### Fixed

- K-line pushes: only completed bars are emitted (revisions optional via
  `handle_revised_bars`), with a flush loop for the last bar of a session.
- Modify/cancel now generate `OrderUpdated`, `OrderModifyRejected` and
  `OrderCancelRejected`; a venue `FAILED` on a working order is mapped to canceled.
- Requests time out (`request_timeout`, default 15s) instead of hanging forever; the
  keepalive loop also detects half-open links by watching for OpenD replies.
- Historical bars: pagination via `nextReqKey`, market-local time strings with
  seconds for intraday bars, sensible default lookback, `limit=0` means unbounded.
- Balances are cash based (`cash`/`frozen_cash`, per-currency `cash_info_list`),
  margin accounts publish margin balances, balances refresh after order/fill pushes.
- Exchange timestamps are used for `ts_event`; order book deltas carry `F_SNAPSHOT`/`F_LAST`
  flags, sequence numbers and honour `depth`; L3 subscriptions are rejected.
- CN instruments and balances use `CNH` consistently (Futu's only RMB currency).
- Official `SecurityType` values (`Drvt=8`, `Future=10`) are recognised.
- Execution push channel is registered before `sub_acc_push` so no push is lost.

### Added

- Order types: `STOP_MARKET`, `STOP_LIMIT`, `MARKET_IF_TOUCHED`, `LIMIT_IF_TOUCHED`,
  `TRAILING_STOP_MARKET`, `TRAILING_STOP_LIMIT`; `GTC`/`DAY`; US pre/after-market
  fills (`fill_outside_rth` config or `FUTU_RTH:1` order tag).
- `poll_push_async` (pyo3-async-runtimes) so no worker thread is blocked while waiting
  for pushes; `connection_generation`, `is_encrypted`, `get_kl` on `PyFutuClient`.
- RSA/AES encrypted transport wired end-to-end (`rsa_key_path`).
- OpenD `Notify` (1003) decoding: gateway events, connection status, quota usage.
- Instrument provider: batched `load_ids_async`, `load_all_async` with
  `venues`/`markets`/`plates`/`option_chains` filters, `load_option_chain_async`.
- `hk_tick_size()` helper (HKEX spread table); `_rust.pyi` type stubs; `py.typed`.
- Fake OpenD end-to-end tests (Rust and Python), ruff/mypy configuration, CI lint job,
  `regenerate-protos` cargo feature for `prost-build`.

### Changed

- `parse_futu_trade_tick` returns `None` for zero-volume prints.
- `FutuLiveDataClient`/`FutuLiveExecutionClient` accept a `connection` manager;
  the `connect_lock` argument is kept for backwards compatibility only.
- `get_history_kl` follows pagination automatically; `place_order`/`modify_order`
  gained conditional-order parameters.

## 0.4.2 and earlier

See the git history.
