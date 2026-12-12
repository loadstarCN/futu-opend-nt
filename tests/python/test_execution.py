"""Tests for the execution client: funds parsing and the push -> event pipeline.

The execution client is exercised with a real NautilusTrader ``Cache`` and
``MessageBus`` (events sent to ``ExecEngine.process`` are captured and applied
to the cached order, mimicking the execution engine) and a mocked Rust client.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import CancelAllOrders, CancelOrder, ModifyOrder, SubmitOrder
from nautilus_trader.model.enums import AccountType, OrderSide, OrderStatus, TimeInForce
from nautilus_trader.model.events import (
    OrderAccepted,
    OrderCanceled,
    OrderCancelRejected,
    OrderFilled,
    OrderModifyRejected,
    OrderRejected,
    OrderSubmitted,
    OrderUpdated,
)
from nautilus_trader.model.identifiers import AccountId, ClientOrderId, StrategyId, TraderId, VenueOrderId
from nautilus_trader.model.objects import Currency, Price, Quantity
from nautilus_trader.test_kit.stubs.events import TestEventStubs
from nautilus_trader.test_kit.stubs.execution import TestExecStubs

from futu_opend_nt.config import FutuExecClientConfig
from futu_opend_nt.constants import (
    FUTU_MODIFY_ORDER_OP_CANCEL,
    FUTU_MODIFY_ORDER_OP_NORMAL,
    FUTU_ORDER_STATUS_CANCELLED_ALL,
    FUTU_ORDER_STATUS_CANCELLED_PART,
    FUTU_ORDER_STATUS_FAILED,
    FUTU_ORDER_STATUS_FILLED_ALL,
    FUTU_ORDER_STATUS_FILLED_PART,
    FUTU_ORDER_STATUS_SUBMIT_FAILED,
    FUTU_ORDER_STATUS_SUBMITTED,
    FUTU_ORDER_TYPE_NORMAL,
    FUTU_TIF_DAY,
    FUTU_TIF_GTC,
    FUTU_TRD_MARKET_HK,
    FUTU_TRD_MARKET_US,
    FUTU_TRD_SEC_MARKET_HK,
    FUTU_TRD_SIDE_BUY,
)
from futu_opend_nt.execution import (
    FutuLiveExecutionClient,
    parse_funds_to_balance,
    parse_funds_to_balances,
    parse_funds_to_margins,
)
from futu_opend_nt.parsing.instruments import parse_futu_instrument
from futu_opend_nt.providers import FutuInstrumentProvider

USD = Currency.from_str("USD")
HKD = Currency.from_str("HKD")

ACC_ID = 12345
ACCOUNT_ID = AccountId(f"FUTU-{ACC_ID}")
TRADER_ID = TraderId("TESTER-000")
STRATEGY_ID = StrategyId("S-001")


# ─────────────────────────────────────────────────────────
# Funds parsing
# ─────────────────────────────────────────────────────────


class TestParseFundsToBalance:
    """Balances are cash-based: total=cash, locked=frozen_cash, free=cash-frozen."""

    def test_cash_minus_frozen(self):
        funds = {"total_assets": 10000.0, "cash": 8000.0, "frozen_cash": 500.0, "available_funds": None}
        b = parse_funds_to_balance(funds, USD)
        assert float(b.total) == 8000.0
        assert float(b.free) == 7500.0
        assert float(b.locked) == 500.0
        assert str(b.currency) == "USD"

    def test_total_assets_is_ignored(self):
        """Position market value must not be counted as spendable cash."""
        funds = {"total_assets": 50000.0, "market_val": 42000.0, "cash": 8000.0, "frozen_cash": 0.0}
        b = parse_funds_to_balance(funds, USD)
        assert float(b.total) == 8000.0
        assert float(b.free) == 8000.0

    def test_no_frozen(self):
        funds = {"cash": 4173.12, "frozen_cash": 0.0, "available_funds": None, "power": 4173.12}
        b = parse_funds_to_balance(funds, USD)
        assert float(b.free) == 4173.12
        assert float(b.locked) == 0.0

    def test_missing_fields_default_zero(self):
        b = parse_funds_to_balance({}, USD)
        assert float(b.total) == 0.0
        assert float(b.free) == 0.0
        assert float(b.locked) == 0.0

    def test_invariant_total_minus_locked_equals_free(self):
        funds = {"cash": 6000.0, "frozen_cash": 1234.56}
        b = parse_funds_to_balance(funds, HKD)
        assert abs(float(b.total) - float(b.locked) - float(b.free)) < 0.001


class TestParseFundsToBalances:
    def test_single_currency_uses_account_currency(self):
        funds = {"cash": 100.0, "frozen_cash": 10.0, "currency": 1}  # HKD
        balances = parse_funds_to_balances(funds, USD)
        assert len(balances) == 1
        assert str(balances[0].currency) == "HKD"
        assert float(balances[0].free) == 90.0

    def test_multi_currency_cash_info_list(self):
        funds = {
            "cash": 1.0,
            "frozen_cash": 0.0,
            "currency": 1,
            "cash_info_list": [
                {"currency": 1, "cash": 1000.0, "available_balance": 900.0, "net_cash_power": 900.0},
                {"currency": 2, "cash": 500.0, "available_balance": 500.0, "net_cash_power": 500.0},
                {"currency": 3, "cash": 0.0, "available_balance": 0.0, "net_cash_power": 0.0},
                {"currency": 999, "cash": 5.0},  # unknown currency ignored
            ],
        }
        balances = parse_funds_to_balances(funds, USD)
        by_ccy = {str(b.currency): b for b in balances}
        assert set(by_ccy) == {"HKD", "USD", "CNH"}
        assert float(by_ccy["HKD"].total) == 1000.0
        assert float(by_ccy["HKD"].locked) == 100.0
        assert float(by_ccy["HKD"].free) == 900.0
        assert float(by_ccy["USD"].free) == 500.0

    def test_available_above_cash_means_nothing_locked(self):
        funds = {"cash_info_list": [{"currency": 2, "cash": 100.0, "available_balance": 250.0}]}
        balances = parse_funds_to_balances(funds, USD)
        assert float(balances[0].locked) == 0.0
        assert float(balances[0].free) == 100.0


class TestParseFundsToMargins:
    def test_no_margin_fields(self):
        assert parse_funds_to_margins({"cash": 1.0}, USD) == []

    def test_margin_fields(self):
        margins = parse_funds_to_margins({"initial_margin": 100.0, "maintenance_margin": 50.0}, USD)
        assert len(margins) == 1
        assert float(margins[0].initial) == 100.0
        assert float(margins[0].maintenance) == 50.0


# ─────────────────────────────────────────────────────────
# Execution client harness
# ─────────────────────────────────────────────────────────


HK_INSTRUMENT = parse_futu_instrument({"market": 1, "code": "00700", "lot_size": 100, "sec_type": 3})
US_INSTRUMENT = parse_futu_instrument({"market": 11, "code": "AAPL", "lot_size": 1, "sec_type": 3})


class Harness:
    """Real cache/msgbus + mocked Rust client; captured events are applied to orders."""

    def __init__(self, **config_kwargs):
        self.loop = asyncio.new_event_loop()
        self.clock = LiveClock()
        self.msgbus = MessageBus(trader_id=TRADER_ID, clock=self.clock)
        self.cache = Cache()
        self.cache.add_instrument(HK_INSTRUMENT)
        self.cache.add_instrument(US_INSTRUMENT)
        self.rust = MagicMock()
        self.rust.place_order.return_value = {"order_id": 555, "order_id_ex": "EX555"}
        self.rust.modify_order.return_value = None
        self.events: list = []
        self.account_states: list = []
        self.msgbus.register(endpoint="ExecEngine.process", handler=self._on_event)
        self.msgbus.register(endpoint="Portfolio.update_account", handler=self.account_states.append)

        config = FutuExecClientConfig(trd_env=0, acc_id=ACC_ID, trd_market=FUTU_TRD_MARKET_HK, **config_kwargs)
        self.client = FutuLiveExecutionClient(
            loop=self.loop,
            client=self.rust,
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
            instrument_provider=FutuInstrumentProvider(self.rust),
            config=config,
        )
        self.client._set_account_id(ACCOUNT_ID)
        self.client._trd_market_auth_list = [FUTU_TRD_MARKET_HK, FUTU_TRD_MARKET_US]

    def _on_event(self, event) -> None:
        self.events.append(event)
        order = self.cache.order(event.client_order_id)
        if order is not None:
            order.apply(event)
            self.cache.update_order(order)

    def events_of(self, cls):
        return [e for e in self.events if isinstance(e, cls)]

    def add_limit_order(self, client_order_id="O-1", instrument=HK_INSTRUMENT, price="300.000", qty=100, submitted=True, **kwargs):
        kwargs.setdefault("time_in_force", TimeInForce.DAY)
        order = TestExecStubs.limit_order(
            instrument=instrument,
            order_side=OrderSide.BUY,
            price=Price.from_str(price),
            quantity=Quantity.from_int(qty),
            client_order_id=ClientOrderId(client_order_id),
            trader_id=TRADER_ID,
            strategy_id=STRATEGY_ID,
            **kwargs,
        )
        self.cache.add_order(order)
        if submitted:
            order.apply(TestEventStubs.order_submitted(order, account_id=ACCOUNT_ID))
            self.cache.update_order(order)
        return order

    def accept(self, order, venue_order_id="555"):
        order.apply(TestEventStubs.order_accepted(order, account_id=ACCOUNT_ID, venue_order_id=VenueOrderId(venue_order_id)))
        self.cache.update_order(order)

    def pending_update(self, order):
        """The strategy applies OrderPendingUpdate before sending ModifyOrder."""
        order.apply(TestEventStubs.order_pending_update(order))
        self.cache.update_order(order)

    def pending_cancel(self, order):
        """The strategy applies OrderPendingCancel before sending CancelOrder/CancelAllOrders."""
        order.apply(TestEventStubs.order_pending_cancel(order))
        self.cache.update_order(order)

    def run(self, coro):
        return self.loop.run_until_complete(coro)

    def order_push(self, order_id=555, status=FUTU_ORDER_STATUS_SUBMITTED, remark="", **extra):
        order = {
            "trd_side": FUTU_TRD_SIDE_BUY,
            "order_type": FUTU_ORDER_TYPE_NORMAL,
            "order_status": status,
            "order_id": order_id,
            "order_id_ex": f"EX{order_id}",
            "code": "00700",
            "name": "TENCENT",
            "qty": 100.0,
            "price": 300.0,
            "fill_qty": 0.0,
            "fill_avg_price": 0.0,
            "sec_market": FUTU_TRD_SEC_MARKET_HK,
            "create_timestamp": 1718400000.0,
            "update_timestamp": 1718400001.0,
            "time_in_force": FUTU_TIF_DAY,
            "remark": remark,
            "last_err_msg": "",
        }
        order.update(extra)
        return {"trd_env": 0, "acc_id": ACC_ID, "order": order}

    def fill_push(self, order_id=555, fill_id=9001, qty=100.0, price=299.8):
        return {
            "trd_env": 0,
            "acc_id": ACC_ID,
            "fill": {
                "trd_side": FUTU_TRD_SIDE_BUY,
                "fill_id": fill_id,
                "fill_id_ex": f"FEX{fill_id}",
                "order_id": order_id,
                "order_id_ex": f"EX{order_id}",
                "code": "00700",
                "name": "TENCENT",
                "qty": qty,
                "price": price,
                "sec_market": FUTU_TRD_SEC_MARKET_HK,
                "create_timestamp": 1718400002.0,
                "status": 0,
            },
        }


@pytest.fixture
def h():
    harness = Harness()
    yield harness
    # Order events schedule a delayed balance refresh on this private loop.
    pending = asyncio.all_tasks(harness.loop)
    for task in pending:
        task.cancel()
    if pending:
        harness.loop.run_until_complete(asyncio.wait(pending))
    harness.loop.close()


class TestSubmitOrder:
    def test_submit_places_order_with_remark_and_indexes_venue_id(self, h):
        order = h.add_limit_order(submitted=False)
        cmd = SubmitOrder(trader_id=TRADER_ID, strategy_id=STRATEGY_ID, order=order, command_id=UUID4(), ts_init=0)

        h.run(h.client._submit_order(cmd))

        assert h.events_of(OrderSubmitted)
        assert not h.events_of(OrderRejected)
        args = h.rust.place_order.call_args.args
        # (trd_env, acc_id, trd_market, trd_side, order_type, code, qty, price, sec_market, remark, tif, rth, aux, ...)
        assert args[0:3] == (0, ACC_ID, FUTU_TRD_MARKET_HK)
        assert args[3] == FUTU_TRD_SIDE_BUY
        assert args[4] == FUTU_ORDER_TYPE_NORMAL
        assert args[5] == "00700"
        assert args[6] == 100.0
        assert args[7] == 300.0
        assert args[8] == FUTU_TRD_SEC_MARKET_HK
        assert args[9] == "O-1"  # remark carries the client order id
        assert args[10] == FUTU_TIF_DAY
        assert h.cache.client_order_id(VenueOrderId("555")) == ClientOrderId("O-1")
        assert h.cache.venue_order_id(ClientOrderId("O-1")) == VenueOrderId("555")

    def test_submit_routes_us_instrument_to_us_market(self, h):
        order = h.add_limit_order(client_order_id="O-US", instrument=US_INSTRUMENT, price="190.00", qty=10, submitted=False)
        cmd = SubmitOrder(trader_id=TRADER_ID, strategy_id=STRATEGY_ID, order=order, command_id=UUID4(), ts_init=0)
        h.run(h.client._submit_order(cmd))
        assert h.rust.place_order.call_args.args[2] == FUTU_TRD_MARKET_US

    @pytest.mark.parametrize("instrument", [HK_INSTRUMENT, US_INSTRUMENT])
    def test_simulated_gtc_is_never_shortened_to_day(self, h, instrument):
        order = h.add_limit_order(instrument=instrument, submitted=False, time_in_force=TimeInForce.GTC)
        h.run(h.client._submit_order(SimpleNamespace(order=order)))
        h.rust.place_order.assert_not_called()
        assert order.status == OrderStatus.REJECTED
        assert "DAY" in h.events_of(OrderRejected)[0].reason

    @pytest.mark.parametrize("tif, wire", [(TimeInForce.GTC, FUTU_TIF_GTC), (TimeInForce.DAY, FUTU_TIF_DAY)])
    def test_live_limit_keeps_requested_validity(self, h, tif, wire):
        h.client._trd_env = 1
        order = h.add_limit_order(submitted=False, time_in_force=tif)
        cmd = SubmitOrder(trader_id=TRADER_ID, strategy_id=STRATEGY_ID, order=order, command_id=UUID4(), ts_init=0)
        h.run(h.client._submit_order(cmd))
        assert h.rust.place_order.call_args.args[10] == wire

    def test_submit_unsupported_tif_is_rejected_locally(self, h):
        order = h.add_limit_order(submitted=False, time_in_force=TimeInForce.IOC)
        cmd = SubmitOrder(trader_id=TRADER_ID, strategy_id=STRATEGY_ID, order=order, command_id=UUID4(), ts_init=0)
        h.run(h.client._submit_order(cmd))
        assert not h.rust.place_order.called
        rejected = h.events_of(OrderRejected)
        assert len(rejected) == 1
        assert "time-in-force" in rejected[0].reason

    def test_submit_venue_error_is_rejected(self, h):
        h.rust.place_order.side_effect = RuntimeError("Place order failed: insufficient funds")
        order = h.add_limit_order(submitted=False)
        cmd = SubmitOrder(trader_id=TRADER_ID, strategy_id=STRATEGY_ID, order=order, command_id=UUID4(), ts_init=0)
        h.run(h.client._submit_order(cmd))
        rejected = h.events_of(OrderRejected)
        assert len(rejected) == 1
        assert "insufficient funds" in rejected[0].reason
        assert order.status == OrderStatus.REJECTED


class TestOrderPush:
    def test_submitted_push_generates_accepted(self, h):
        order = h.add_limit_order()
        h.cache.add_venue_order_id(order.client_order_id, VenueOrderId("555"))

        h.client._handle_push_order(h.order_push())

        accepted = h.events_of(OrderAccepted)
        assert len(accepted) == 1
        assert accepted[0].venue_order_id == VenueOrderId("555")
        assert accepted[0].ts_event == 1718400001 * 1_000_000_000
        assert order.status == OrderStatus.ACCEPTED

    def test_push_before_place_order_returns_matches_via_remark(self, h):
        """The venue can push before place_order() returns; remark resolves the order."""
        order = h.add_limit_order(client_order_id="O-REMARK")

        h.client._handle_push_order(h.order_push(order_id=777, remark="O-REMARK"))

        assert len(h.events_of(OrderAccepted)) == 1
        assert h.cache.client_order_id(VenueOrderId("777")) == ClientOrderId("O-REMARK")
        assert order.status == OrderStatus.ACCEPTED

    def test_external_order_push_ignored(self, h):
        h.client._handle_push_order(h.order_push(order_id=999, remark="manual"))
        assert h.events == []

    def test_wrong_account_ignored(self, h):
        order = h.add_limit_order()
        h.cache.add_venue_order_id(order.client_order_id, VenueOrderId("555"))
        data = h.order_push()
        data["acc_id"] = 1
        h.client._handle_push_order(data)
        assert h.events == []

    def test_duplicate_accepted_push_is_idempotent(self, h):
        order = h.add_limit_order()
        h.cache.add_venue_order_id(order.client_order_id, VenueOrderId("555"))
        h.client._handle_push_order(h.order_push())
        h.client._handle_push_order(h.order_push())
        assert len(h.events_of(OrderAccepted)) == 1
        assert len(h.events_of(OrderUpdated)) == 0

    def test_ack_push_during_pending_update_is_silent(self, h):
        """The modify request path emits OrderUpdated; the venue ack must not duplicate it."""
        order = h.add_limit_order()
        h.accept(order)
        h.pending_update(order)
        h.client._handle_push_order(h.order_push(price=310.0))
        assert h.events_of(OrderUpdated) == []
        assert order.status == OrderStatus.PENDING_UPDATE

    def test_submit_failed_reason_never_leaks_remark(self, h):
        order = h.add_limit_order()
        h.cache.add_venue_order_id(order.client_order_id, VenueOrderId("555"))
        h.client._handle_push_order(h.order_push(status=FUTU_ORDER_STATUS_SUBMIT_FAILED, remark="O-1", last_err_msg=""))
        rejected = h.events_of(OrderRejected)
        assert len(rejected) == 1
        assert "O-1" not in rejected[0].reason
        assert "status" in rejected[0].reason

    def test_accepted_push_with_new_price_generates_updated(self, h):
        order = h.add_limit_order()
        h.accept(order)
        h.client._handle_push_order(h.order_push(price=310.0))
        updated = h.events_of(OrderUpdated)
        assert len(updated) == 1
        assert str(updated[0].price) == "310.000"
        assert order.price == Price.from_str("310.000")

    def test_cancelled_push_generates_canceled(self, h):
        order = h.add_limit_order()
        h.accept(order)
        h.client._handle_push_order(h.order_push(status=FUTU_ORDER_STATUS_CANCELLED_ALL))
        assert len(h.events_of(OrderCanceled)) == 1
        assert order.status == OrderStatus.CANCELED

    def test_submit_failed_push_generates_rejected(self, h):
        order = h.add_limit_order()
        h.cache.add_venue_order_id(order.client_order_id, VenueOrderId("555"))
        h.client._handle_push_order(h.order_push(status=FUTU_ORDER_STATUS_SUBMIT_FAILED, last_err_msg="price out of range"))
        rejected = h.events_of(OrderRejected)
        assert len(rejected) == 1
        assert rejected[0].reason == "price out of range"

    def test_failed_after_accept_becomes_canceled(self, h):
        """FAILED on a working order can't be REJECTED (invalid FSM); it is treated as canceled."""
        order = h.add_limit_order()
        h.accept(order)
        h.client._handle_push_order(h.order_push(status=FUTU_ORDER_STATUS_FAILED, last_err_msg="venue error"))
        assert len(h.events_of(OrderRejected)) == 0
        assert len(h.events_of(OrderCanceled)) == 1
        assert order.status == OrderStatus.CANCELED

    def test_filled_status_before_accept_generates_accepted(self, h):
        order = h.add_limit_order()
        h.cache.add_venue_order_id(order.client_order_id, VenueOrderId("555"))
        h.client._handle_push_order(h.order_push(status=FUTU_ORDER_STATUS_FILLED_ALL, fill_qty=100.0))
        assert len(h.events_of(OrderAccepted)) == 1
        assert len(h.events_of(OrderFilled)) == 0  # cumulative average missing


class TestFillPush:
    def test_fill_generates_filled(self, h):
        order = h.add_limit_order()
        h.accept(order)

        h.client._handle_push_fill(h.fill_push())

        fills = h.events_of(OrderFilled)
        assert len(fills) == 1
        fill = fills[0]
        assert fill.trade_id.value == "9001"
        assert str(fill.last_px) == "299.800"
        assert int(fill.last_qty) == 100
        assert str(fill.currency) == "HKD"
        assert fill.ts_event == 1718400002 * 1_000_000_000
        assert order.status == OrderStatus.FILLED

    def test_fill_without_prior_accept_emits_accept_first(self, h):
        order = h.add_limit_order()
        h.cache.add_venue_order_id(order.client_order_id, VenueOrderId("555"))
        h.client._handle_push_fill(h.fill_push(qty=40.0))
        assert [type(e) for e in h.events] == [OrderAccepted, OrderFilled]
        assert order.status == OrderStatus.PARTIALLY_FILLED

    def test_duplicate_fill_ignored(self, h):
        order = h.add_limit_order()
        h.accept(order)
        h.client._handle_push_fill(h.fill_push(qty=40.0))
        h.client._handle_push_fill(h.fill_push(qty=40.0))
        assert len(h.events_of(OrderFilled)) == 1

    def test_cancelled_fill_ignored(self, h):
        order = h.add_limit_order()
        h.accept(order)
        data = h.fill_push()
        data["fill"]["status"] = 1
        h.client._handle_push_fill(data)
        assert h.events == []

    def test_fill_for_unknown_order_ignored(self, h):
        h.client._handle_push_fill(h.fill_push(order_id=4242))
        assert h.events == []


class TestModifyCancel:
    def test_modify_success_generates_updated(self, h):
        order = h.add_limit_order()
        h.accept(order)
        h.pending_update(order)
        cmd = ModifyOrder(
            trader_id=TRADER_ID, strategy_id=STRATEGY_ID, instrument_id=order.instrument_id,
            client_order_id=order.client_order_id, venue_order_id=VenueOrderId("555"),
            quantity=Quantity.from_int(200), price=Price.from_str("305.000"), trigger_price=None,
            command_id=UUID4(), ts_init=0,
        )
        h.run(h.client._modify_order(cmd))
        args = h.rust.modify_order.call_args.args
        assert args[3] == 555
        assert args[4] == FUTU_MODIFY_ORDER_OP_NORMAL
        assert args[5] == 200.0
        assert args[6] == 305.0
        assert len(h.events_of(OrderUpdated)) == 1
        assert order.quantity == Quantity.from_int(200)
        assert order.status == OrderStatus.ACCEPTED

    def test_modify_failure_generates_modify_rejected(self, h):
        order = h.add_limit_order()
        h.accept(order)
        h.pending_update(order)
        h.rust.modify_order.side_effect = RuntimeError("Modify order failed: not allowed")
        cmd = ModifyOrder(
            trader_id=TRADER_ID, strategy_id=STRATEGY_ID, instrument_id=order.instrument_id,
            client_order_id=order.client_order_id, venue_order_id=VenueOrderId("555"),
            quantity=None, price=Price.from_str("305.000"), trigger_price=None,
            command_id=UUID4(), ts_init=0,
        )
        h.run(h.client._modify_order(cmd))
        assert len(h.events_of(OrderModifyRejected)) == 1
        assert order.status == OrderStatus.ACCEPTED  # back from PENDING_UPDATE

    def test_cancel_failure_generates_cancel_rejected(self, h):
        order = h.add_limit_order()
        h.accept(order)
        h.pending_cancel(order)
        h.rust.modify_order.side_effect = RuntimeError("Modify order failed: already filled")
        cmd = CancelOrder(
            trader_id=TRADER_ID, strategy_id=STRATEGY_ID, instrument_id=order.instrument_id,
            client_order_id=order.client_order_id, venue_order_id=VenueOrderId("555"),
            command_id=UUID4(), ts_init=0,
        )
        h.run(h.client._cancel_order(cmd))
        assert len(h.events_of(OrderCancelRejected)) == 1
        assert order.status == OrderStatus.ACCEPTED

    def test_cancel_all_only_touches_matching_instrument(self, h):
        hk = h.add_limit_order(client_order_id="O-HK")
        h.accept(hk, "1")
        us = h.add_limit_order(client_order_id="O-US", instrument=US_INSTRUMENT, price="190.00", qty=10)
        h.accept(us, "2")
        h.pending_cancel(hk)  # the strategy marks matching orders before sending the command

        cmd = CancelAllOrders(
            trader_id=TRADER_ID, strategy_id=STRATEGY_ID, instrument_id=HK_INSTRUMENT.id,
            order_side=OrderSide.NO_ORDER_SIDE, command_id=UUID4(), ts_init=0,
        )
        h.run(h.client._cancel_all_orders(cmd))

        assert h.rust.modify_order.call_count == 1
        args = h.rust.modify_order.call_args.args
        assert args[3] == 1  # the HK order only
        assert args[4] == FUTU_MODIFY_ORDER_OP_CANCEL
        assert hk.status == OrderStatus.PENDING_CANCEL
        assert us.status == OrderStatus.ACCEPTED

    def test_cancel_all_respects_side(self, h):
        hk = h.add_limit_order(client_order_id="O-HK")
        h.accept(hk, "1")
        h.pending_cancel(hk)
        cmd = CancelAllOrders(
            trader_id=TRADER_ID, strategy_id=STRATEGY_ID, instrument_id=HK_INSTRUMENT.id,
            order_side=OrderSide.SELL, command_id=UUID4(), ts_init=0,
        )
        h.run(h.client._cancel_all_orders(cmd))
        assert h.rust.modify_order.call_count == 0


class TestAccountRefresh:
    @pytest.mark.parametrize("market,currency", [(1, 1), (2, 2), (3, 3), (4, 3), (5, 1)])
    def test_unified_account_requests_settlement_currency(self, h, market, currency):
        h.client._trd_market = market
        h.client._trd_market_auth_list = [market]
        h.rust.get_funds.return_value = {
            "cash_info_list": [{"currency": 1, "cash": 123}, {"currency": 2, "cash": 45}],
        }
        balances, _ = h.run(h.client._get_account_balances())
        h.rust.get_funds.assert_called_once_with(0, ACC_ID, market, currency)
        assert {b.currency.code: float(b.total) for b in balances} == {"HKD": 123, "USD": 45}

    def test_refresh_failure_keeps_last_state(self, h):
        h.rust.get_funds.return_value = {"cash": 1000.0, "frozen_cash": 0.0, "currency": 1}
        h.run(h.client._update_account_state(initial=True))
        assert len(h.account_states) == 1
        h.rust.get_funds.side_effect = RuntimeError("Get funds failed: timeout")
        h.run(h.client._update_account_state())
        assert len(h.account_states) == 1  # no zero-balance state pushed on a transient failure

    def test_initial_failure_does_not_report_a_fabricated_balance(self, h):
        h.rust.get_funds.side_effect = RuntimeError("Get funds failed: timeout")
        with pytest.raises(RuntimeError, match="confirmed balances"):
            h.run(h.client._update_account_state(initial=True))
        assert not h.account_states

    def test_confirmed_zero_balance_is_reported(self, h):
        h.rust.get_funds.return_value = {"cash": 0.0, "currency": 1}
        h.run(h.client._update_account_state(initial=True))
        assert len(h.account_states) == 1
        assert float(h.account_states[0].balances[0].total) == 0.0

    def test_account_discovery_treats_missing_status_as_active(self, h):
        h.client._acc_id = 0
        h.rust.get_acc_list.return_value = [
            {"acc_id": 777, "trd_env": 0, "acc_status": None, "trd_market_auth_list": [FUTU_TRD_MARKET_HK], "acc_type": 1},
        ]
        h.run(h.client._discover_account())
        assert h.client._acc_id == 777


class TestAccountType:
    def test_margin_config_sets_margin_account(self):
        harness = Harness(account_type="MARGIN")
        try:
            assert harness.client.account_type == AccountType.MARGIN
        finally:
            harness.loop.close()

    def test_default_is_cash(self, h):
        assert h.client.account_type == AccountType.CASH


class TestPushDefensive:
    """Malformed pushes must never raise out of the handlers."""

    def test_missing_order_key(self, h):
        h.client._handle_push_order({"trd_env": 0, "acc_id": ACC_ID})

    def test_missing_order_status(self, h):
        h.client._handle_push_order({"trd_env": 0, "acc_id": ACC_ID, "order": {"order_id": 1}})

    def test_missing_order_id(self, h):
        h.client._handle_push_order({"trd_env": 0, "acc_id": ACC_ID, "order": {"order_status": 5}})

    def test_empty_data(self, h):
        h.client._handle_push_order({})
        h.client._handle_push_fill({})

    def test_missing_fill_key(self, h):
        h.client._handle_push_fill({"trd_env": 0, "acc_id": ACC_ID})

    def test_fill_missing_order_id(self, h):
        h.client._handle_push_fill({"trd_env": 0, "acc_id": ACC_ID, "fill": {"fill_id": 1}})
        assert h.events == []


def _submit(h):
    order = h.add_limit_order(submitted=False)
    h.run(h.client._submit_order(SimpleNamespace(order=order)))
    return order


class TestOrderRecovery:
    def test_simulated_cumulative_fills_use_incremental_notional(self, h):
        order = _submit(h)
        for qty, avg in [(40, 299.5), (40, 299.5), (10, 299.0), (100, 299.8), (100, 299.8)]:
            status = FUTU_ORDER_STATUS_FILLED_ALL if qty == 100 else FUTU_ORDER_STATUS_FILLED_PART
            h.client._handle_push_order(h.order_push(status=status, fill_qty=qty, fill_avg_price=avg))
        fills = h.events_of(OrderFilled)
        assert [(int(e.last_qty), float(e.last_px)) for e in fills] == [(40, 299.5), (60, 300.0)]
        assert len({e.trade_id for e in fills}) == 2
        assert order.status == OrderStatus.FILLED

    def test_cancel_reports_final_partial_execution_first(self, h):
        order = _submit(h)
        h.client._handle_push_order(h.order_push(
            status=FUTU_ORDER_STATUS_CANCELLED_PART, fill_qty=35, fill_avg_price=299.0,
        ))
        assert [type(e) for e in h.events] == [OrderSubmitted, OrderAccepted, OrderFilled, OrderCanceled]
        assert int(order.filled_qty) == 35
        assert order.status == OrderStatus.CANCELED

    def test_live_order_totals_do_not_invent_fills(self, h):
        h.client._trd_env = 1
        order = _submit(h)
        data = h.order_push(status=FUTU_ORDER_STATUS_FILLED_ALL, fill_qty=100, fill_avg_price=299.8)
        h.client._handle_push_order(dict(data, trd_env=1))
        assert order.status == OrderStatus.ACCEPTED
        h.client._handle_push_fill(dict(h.fill_push(), trd_env=1))
        assert [e.trade_id.value for e in h.events_of(OrderFilled)] == ["9001"]

    @pytest.mark.parametrize("via_push", [True, False])
    def test_live_fill_before_mapping_replayed_once(self, h, via_push):
        h.client._trd_env = 1
        data = dict(h.fill_push(), trd_env=1)
        h.client._handle_push_fill(data)
        h.client._handle_push_fill(data)
        if via_push:
            order = h.add_limit_order()
            h.client._handle_push_order(dict(h.order_push(remark=order.client_order_id.value), trd_env=1))
        else:
            order = _submit(h)
        h.client._handle_push_fill(data)
        assert len(h.events_of(OrderFilled)) == 1
        assert int(order.filled_qty) == 100

    def test_invalid_fill_does_not_suppress_corrected_replay(self, h):
        order = _submit(h)
        h.client._handle_push_fill(h.fill_push(qty=0))
        assert not h.events_of(OrderFilled)
        h.client._handle_push_fill(h.fill_push())
        assert order.status == OrderStatus.FILLED

    def test_wrong_symbol_cannot_bind_matching_remark(self, h):
        order = h.add_limit_order()
        h.client._handle_push_order(h.order_push(remark=order.client_order_id.value, code="00941"))
        assert h.cache.venue_order_id(order.client_order_id) is None
        assert order.status == OrderStatus.SUBMITTED

    def test_order_id_must_round_trip(self, h):
        order = h.add_limit_order(client_order_id="A" * 65, submitted=False)
        h.run(h.client._submit_order(SimpleNamespace(order=order)))
        assert order.status == OrderStatus.REJECTED
        h.rust.place_order.assert_not_called()

    def test_live_timeout_recovers_execution_from_deal_list(self, h):
        h.client._trd_env = 1
        h.rust.place_order.side_effect = ConnectionError("lost reply")
        h.rust.get_order_list.return_value = [h.order_push(
            remark="O-1", status=FUTU_ORDER_STATUS_FILLED_ALL, fill_qty=100, fill_avg_price=299.8,
        )["order"]]
        h.rust.get_order_fill_list.return_value = [h.fill_push()["fill"], h.fill_push(order_id=999)["fill"]]
        order = _submit(h)
        h.client._handle_push_fill(dict(h.fill_push(), trd_env=1))
        assert order.status == OrderStatus.FILLED
        assert len(h.events_of(OrderFilled)) == 1
        h.rust.place_order.assert_called_once()

    def test_timeout_then_delayed_confirmation(self, h):
        h.rust.place_order.side_effect = RuntimeError("Place order failed: request timed out")
        h.rust.get_order_list.return_value = []
        order = _submit(h)
        assert order.status == OrderStatus.SUBMITTED
        h.client._handle_push_order(h.order_push(remark=order.client_order_id.value))
        h.run(h.client._submit_order(SimpleNamespace(order=order)))
        assert order.status == OrderStatus.ACCEPTED
        h.rust.place_order.assert_called_once()

    @pytest.mark.parametrize("code", [-100, -200, -400, -900])
    def test_legacy_envelope_code_triggers_query_without_an_english_timeout_message(self, h, code):
        h.rust.place_order.side_effect = RuntimeError(f"Place order failed: server error (retType={code}): 结果待确认")
        h.rust.get_order_list.return_value = [h.order_push(remark="O-1")["order"]]
        order = _submit(h)
        assert order.status == OrderStatus.ACCEPTED
        h.rust.place_order.assert_called_once()
        h.rust.get_order_list.assert_called_once()

    @pytest.mark.parametrize("missing_id", [True, False])
    def test_unknown_submission_resolved_by_query(self, h, missing_id):
        if missing_id:
            h.rust.place_order.return_value = {}
        else:
            h.rust.place_order.side_effect = ConnectionError("lost response")
        h.rust.get_order_list.return_value = [h.order_push(remark="O-1")["order"]]
        order = _submit(h)
        assert order.status == OrderStatus.ACCEPTED
        h.rust.place_order.assert_called_once()
        h.rust.get_order_list.assert_called_once_with(0, ACC_ID, FUTU_TRD_MARKET_HK)


def _account(**kwargs):
    fields = dict(acc_id=ACC_ID, trd_env=0, acc_status=0, trd_market_auth_list=[1], acc_type=1)
    fields.update(kwargs)
    return fields


class TestSessionSafety:
    @pytest.mark.parametrize("sim_type,option,allowed", [
        (1, True, False), (2, False, False), (3, True, False), (3, False, False),
        (1, False, True), (2, True, True), (4, True, True), (4, False, True),
    ])
    def test_simulation_type_is_checked_for_single_leg_orders(self, h, sim_type, option, allowed):
        from tests.python.test_combo import load_spread

        h.client._sim_acc_type = sim_type
        instrument = US_INSTRUMENT
        if option:
            legs = load_spread(h).legs()
            instrument = h.cache.instrument(legs[0][0])
        local = h.add_limit_order(instrument=instrument, submitted=False, price="0.85")
        h.run(h.client._submit_order(SimpleNamespace(order=local)))
        assert local.status == (OrderStatus.SUBMITTED if allowed else OrderStatus.REJECTED)
        assert h.rust.place_order.call_count == int(allowed)
        h.rust.place_combo_order.assert_not_called()

    def test_subdollar_us_option_is_not_priced_as_an_equity(self, h):
        from tests.python.test_combo import load_spread

        instrument = h.cache.instrument(load_spread(h).legs()[0][0])
        local = h.add_limit_order(instrument=instrument, submitted=False, price="0.851")
        h.run(h.client._submit_order(SimpleNamespace(order=local)))
        assert local.status == OrderStatus.REJECTED
        h.rust.place_order.assert_not_called()

    @pytest.mark.parametrize("missing", ["average", "position_side", "filled_quantity"])
    def test_only_a_complete_followup_snapshot_can_resume_trading(self, h, missing):
        h.rust.connection_generation.return_value = 7
        h.rust.get_acc_list.return_value = [_account()]
        h.rust.get_funds.return_value = {"cash": 100.0}
        row = h.order_push(status=10, fill_qty=40, fill_avg_price=290.0)["order"]
        position = {"code": "00700", "sec_market": 1, "qty": 40, "position_side": 0}
        h.rust.get_order_list.return_value = [row]
        h.rust.get_position_list.return_value = [position]
        if missing == "average":
            row["fill_avg_price"] = None
        elif missing == "filled_quantity":
            row["fill_qty"] = 0
        else:
            position["position_side"] = -1
        reports = []
        h.msgbus.register(endpoint="ExecEngine.reconcile_execution_mass_status", handler=reports.append)
        with pytest.raises(RuntimeError, match="Incomplete reconciliation"):
            h.run(h.client._restore_session())
        assert h.client._recovering and h.client._restored_generation != 7 and not reports
        local = h.add_limit_order(submitted=False)
        h.run(h.client._submit_order(SimpleNamespace(order=local)))
        h.rust.place_order.assert_not_called()
        assert local.status == OrderStatus.REJECTED

        row.update(fill_qty=40, fill_avg_price=290.0)
        position["position_side"] = 0
        h.run(h.client._restore_session())
        assert not h.client._recovering and h.client._restored_generation == 7 and len(reports) == 1
        h.rust.get_order_fill_list.assert_not_called()

    @pytest.mark.parametrize("accounts", [
        [], [_account(trd_env=1)], [_account(acc_status=1)], [_account(trd_market_auth_list=[2])],
        [_account(acc_id=321)], [_account(acc_type=2)],
        [_account(trd_env=False)], [_account(acc_status=False)], [_account(acc_type=True)],
        [_account(acc_id=float(ACC_ID))], [_account(trd_market_auth_list=[True])], [_account(sim_acc_type=True)],
        [_account(), _account(trd_env=1)],
    ])
    def test_bad_account_aborts_connect_without_leaking(self, h, accounts):
        h.rust.get_acc_list.return_value = accounts
        with pytest.raises(RuntimeError):
            h.run(h.client._connect())
        assert h.client._conn.refcount == 0
        h.rust.sub_acc_push.assert_not_called()

    def test_auto_selection_rejects_wrong_environment_and_ambiguity(self, h):
        h.client._acc_id = 0
        for accounts in [[_account(trd_env=1)], [_account(), _account(acc_id=222)]]:
            h.rust.get_acc_list.return_value = accounts
            with pytest.raises(RuntimeError):
                h.run(h.client._discover_account())
            assert h.client._acc_id == 0

    @pytest.mark.parametrize("changed", [None, 0, 2, 3, 4])
    def test_restore_never_switches_paper_product_on_the_same_account(self, h, changed):
        h.rust.get_acc_list.side_effect = [[_account(sim_acc_type=1)], [_account(sim_acc_type=changed)]]
        h.run(h.client._discover_account())
        with pytest.raises(RuntimeError, match="Simulation account type"):
            h.run(h.client._restore_session())
        assert h.client._recovering and h.client._sim_acc_type == 1
        h.rust.sub_acc_push.assert_not_called()
        h.rust.get_funds.assert_not_called()
        h.rust.unlock_trade.assert_not_called()

    def test_unauthorized_market_is_rejected_before_submit(self, h):
        h.client._trd_market_auth_list = [1]
        order = h.add_limit_order(instrument=US_INSTRUMENT, submitted=False)
        h.run(h.client._submit_order(SimpleNamespace(order=order)))
        h.rust.place_order.assert_not_called()
        assert order.status == OrderStatus.REJECTED

    def test_reconnect_requires_subscription_and_full_snapshot(self, h):
        from futu_opend_nt import FutuSessionStatus

        transitions = []
        h.msgbus.subscribe(topic=FutuSessionStatus.TOPIC, handler=transitions.append)
        h.rust.connection_generation.return_value = 7
        h.rust.get_acc_list.return_value = [_account()]
        h.rust.get_funds.return_value = {"cash": 100.0}
        h.rust.sub_acc_push.side_effect = [RuntimeError("unavailable"), None, None]
        h.rust.get_order_list.return_value = []
        h.rust.get_position_list.side_effect = [RuntimeError("offline"), []]
        reports = []
        h.msgbus.register(endpoint="ExecEngine.reconcile_execution_mass_status", handler=reports.append)
        for _ in range(2):
            with pytest.raises(RuntimeError):
                h.run(h.client._restore_session())
            assert h.client._restored_generation != 7
            assert not reports
            assert h.client._recovering
            assert h.client.session_status.state == "RECOVERING"
        h.run(h.client._restore_session())
        assert [(s.state, s.generation) for s in transitions] == [("RECOVERING", None), ("READY", 7)]
        assert h.client._restored_generation == 7
        assert not h.client._recovering
        assert len(reports) == 1
        h.rust.get_order_fill_list.assert_not_called()

    def test_margin_currency_does_not_depend_on_cash_order(self):
        h = Harness(account_type="MARGIN")
        try:
            h.client._trd_market = FUTU_TRD_MARKET_US
            h.rust.get_funds.return_value = dict(
                currency=2, initial_margin=120, maintenance_margin=60,
                cash_info_list=[dict(currency=1, cash=10), dict(currency=2, cash=20)],
            )
            _, margins = h.run(h.client._get_account_balances())
            assert margins[0].initial.currency == USD
            assert margins[0].maintenance.currency == USD
        finally:
            h.loop.close()


def test_report_filters_by_instrument_time_and_fill_status(h):
    h.client._trd_env = 1
    cmd = SimpleNamespace(
        instrument_id=HK_INSTRUMENT.id, venue_order_id=None,
        start=datetime.fromtimestamp(1718400001, UTC), end=datetime.fromtimestamp(1718400002, UTC),
    )
    h.rust.get_order_list.return_value = [
        h.order_push(order_id=11, code="00941")["order"],
        h.order_push(order_id=12, update_timestamp=1718400000.0)["order"],
        h.order_push(order_id=13)["order"],
    ]
    h.rust.get_order_fill_list.return_value = [
        dict(h.fill_push(fill_id=1)["fill"], code="00941"),
        dict(h.fill_push(fill_id=2)["fill"], create_timestamp=1718400003.0),
        h.fill_push(fill_id=3)["fill"],
        dict(h.fill_push(fill_id=4)["fill"], status=1),
    ]
    orders = h.run(h.client.generate_order_status_reports(cmd))
    fills = h.run(h.client.generate_fill_reports(cmd))
    assert [r.venue_order_id.value for r in orders] == ["13"]
    assert [r.trade_id.value for r in fills] == ["3"]


def test_explicit_disconnect_cannot_trade_through_a_shared_data_connection(h):
    h.run(h.client._disconnect())
    order = _submit(h)
    assert order.status == OrderStatus.REJECTED
    h.rust.place_order.assert_not_called()


def test_account_refresh_failure_during_connect_releases_connection(h):
    h.rust.get_acc_list.return_value = [_account()]
    h.rust.get_funds.return_value = {}
    with pytest.raises(RuntimeError, match="confirmed balances"):
        h.run(h.client._connect())
    assert h.client._conn.refcount == 0
    assert not h.account_states
    h.rust.disconnect.assert_called_once()


def test_reconciliation_preserves_explicit_nasdaq_alias(h):
    from nautilus_trader.model.identifiers import InstrumentId

    iid = InstrumentId.from_str("AAPL.NASDAQ")
    cmd = SimpleNamespace(instrument_id=iid, venue_order_id=None)
    h.rust.get_order_list.return_value = [h.order_push(code="AAPL", sec_market=2)["order"]]
    reports = h.run(h.client.generate_order_status_reports(cmd))
    assert [r.instrument_id for r in reports] == [iid]
