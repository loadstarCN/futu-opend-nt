"""Refuse order semantics which the adapter cannot transmit unchanged."""

import asyncio
from types import SimpleNamespace

import pytest
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import SubmitOrderList
from nautilus_trader.model.enums import OrderSide, OrderStatus, TimeInForce, TriggerType
from nautilus_trader.model.events.order import OrderDenied, OrderRejected
from nautilus_trader.model.identifiers import OrderListId
from nautilus_trader.model.objects import Price, Quantity
from nautilus_trader.model.orders.list import OrderList

from futu_opend_nt.parsing.orders import build_futu_order_params
from tests.python.test_execution import HK_INSTRUMENT, STRATEGY_ID, TRADER_ID, US_INSTRUMENT, Harness


@pytest.fixture
def h():
    h = Harness()
    h.factory = OrderFactory(TRADER_ID, STRATEGY_ID, h.clock)
    h.base = dict(instrument_id=HK_INSTRUMENT.id, order_side=OrderSide.BUY, quantity=Quantity.from_int(100))
    try:
        yield h
    finally:
        h.run(h.client._disconnect())
        h.run(h.loop.shutdown_default_executor())
        h.loop.close()


def bracket(h):
    return h.factory.bracket(**h.base, tp_price=Price.from_str("310.000"), sl_trigger_price=Price.from_str("290.000"))


def assert_no_gateway_changes(h):
    h.rust.place_order.assert_not_called()
    h.rust.place_combo_order.assert_not_called()
    h.rust.modify_order.assert_not_called()
    assert not h.client._lookup_tasks


@pytest.mark.parametrize("kind", ["stop_market", "stop_limit", "market_if_touched", "limit_if_touched"])
def test_paper_trading_never_drops_trigger_conditions(h, kind):
    options = {"price": Price.from_str("306.000")} if "limit" in kind else {}
    order = getattr(h.factory, kind)(
        **h.base, trigger_price=Price.from_str("305.000"), time_in_force=TimeInForce.DAY, **options,
    )
    h.cache.add_order(order)
    h.run(h.client._submit_order(SimpleNamespace(order=order)))
    assert order.status == OrderStatus.REJECTED
    assert "LIMIT or MARKET" in h.events_of(OrderRejected)[0].reason
    assert_no_gateway_changes(h)


def test_paper_day_market_order_keeps_the_simulated_route(h):
    order = h.factory.market(**h.base, time_in_force=TimeInForce.DAY)
    h.cache.add_order(order)
    h.run(h.client._submit_order(SimpleNamespace(order=order)))
    args = h.rust.place_order.call_args.args
    assert args[0] == 0 and args[2:6] == (1, 1, 2, "00700") and args[7] is None and args[10] == 0


@pytest.mark.parametrize(
    ("options", "reason"),
    [
        (dict(reduce_only=True), "reduce-only"),
        (dict(quote_quantity=True), "quote quantity"),
        (dict(display_qty=Quantity.from_int(1)), "display"),
        (dict(emulation_trigger=TriggerType.BID_ASK), "emulat"),
    ],
)
def test_single_order_must_not_drop_constraints(h, options, reason):
    order = h.factory.limit(**h.base, price=Price.from_str("300.000"), **options)
    with pytest.raises(ValueError, match=reason):
        build_futu_order_params(order)
    h.cache.add_order(order)
    h.run(h.client._submit_order(SimpleNamespace(order=order)))
    assert order.status == OrderStatus.REJECTED
    assert reason in h.events_of(OrderRejected)[0].reason
    assert_no_gateway_changes(h)


@pytest.mark.parametrize(
    "options",
    [
        dict(trigger_type=TriggerType.BID_ASK),
        dict(trigger_type=TriggerType.MARK_PRICE),
        dict(trigger_type=TriggerType.INDEX_PRICE),
        dict(trigger_instrument_id=US_INSTRUMENT.id),
    ],
)
def test_unsupported_stop_sources_are_not_silently_replaced(h, options):
    order = h.factory.stop_market(**h.base, trigger_price=Price.from_str("305.000"), **options)
    with pytest.raises(ValueError, match="trigger"):
        build_futu_order_params(order)


@pytest.mark.parametrize("tags", [["FUTU_RTH:0", "FUTU_RTH:1"], ["FUTU_RTH:"], ["FUTU_RTH:maybe"]])
def test_invalid_or_conflicting_us_session_tags_are_rejected(h, tags):
    order = h.factory.limit(
        US_INSTRUMENT.id, OrderSide.BUY, Quantity.from_int(100), Price.from_str("190.00"), tags=tags
    )
    with pytest.raises(ValueError, match="FUTU_RTH"):
        build_futu_order_params(order, True)


def test_equivalent_tags_and_default_last_price_trigger_still_work(h):
    order = h.factory.stop_market(
        US_INSTRUMENT.id,
        OrderSide.BUY,
        Quantity.from_int(100),
        trigger_price=Price.from_str("190.00"),
        trigger_type=TriggerType.LAST_PRICE,
        tags=["SOURCE:demo", "FUTU_RTH:yes", "FUTU_RTH:1"],
    )
    params = build_futu_order_params(order)
    assert params["aux_price"] == 190.0 and params["fill_outside_rth"] is True


def test_linked_orders_cannot_bypass_the_list_check_individually(h):
    for order in bracket(h).orders:
        with pytest.raises(ValueError, match="linked"):
            build_futu_order_params(order)
        h.cache.add_order(order)
        h.run(h.client._submit_order(SimpleNamespace(order=order)))
        assert order.status == OrderStatus.REJECTED
    assert_no_gateway_changes(h)


@pytest.mark.parametrize("linked", [True, False])
def test_native_submit_list_denies_each_member_once_without_partial_execution(h, linked):
    if linked:
        orders = bracket(h)
    else:
        orders = OrderList(OrderListId("L-NATIVE-001"), [h.factory.market(**h.base) for _ in range(2)])
    for order in orders.orders:
        h.cache.add_order(order)
    command = SubmitOrderList(TRADER_ID, STRATEGY_ID, orders, UUID4(), 1)
    h.client.submit_order_list(command)
    h.run(asyncio.sleep(0))
    h.run(h.client._submit_order_list(command))
    assert [e.client_order_id for e in h.events_of(OrderDenied)] == [o.client_order_id for o in orders.orders]
    assert len(h.events) == len(orders.orders)
    assert all(o.status == OrderStatus.DENIED for o in orders.orders)
    assert_no_gateway_changes(h)


def test_order_list_does_not_change_existing_or_in_flight_orders(h):
    first = h.add_limit_order(client_order_id="PENDING-1")
    busy = h.add_limit_order(client_order_id="PENDING-2", submitted=False)
    third = h.add_limit_order(client_order_id="PENDING-3", submitted=False)
    h.client._submitting.add(busy.client_order_id.value)
    orders = OrderList(OrderListId("L-NATIVE-002"), [first, busy, third])
    h.run(h.client._submit_order_list(SubmitOrderList(TRADER_ID, STRATEGY_ID, orders, UUID4(), 1)))
    assert [o.status for o in orders.orders] == [OrderStatus.SUBMITTED, OrderStatus.INITIALIZED, OrderStatus.DENIED]
    assert [e.client_order_id for e in h.events] == [third.client_order_id]
    assert_no_gateway_changes(h)
