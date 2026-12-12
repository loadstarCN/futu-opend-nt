"""Exercise the native trade socket and both LiveExecutionEngine queues on loopback."""

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.config import LiveExecEngineConfig
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import CancelOrder, ModifyOrder, SubmitOrder
from nautilus_trader.live.execution_engine import LiveExecutionEngine
from nautilus_trader.model.enums import OrderSide, OrderStatus, TimeInForce
from nautilus_trader.model.events import OrderAccepted, OrderCanceled, OrderFilled, OrderSubmitted, OrderUpdated
from nautilus_trader.model.identifiers import ClientOrderId, VenueOrderId
from nautilus_trader.model.objects import Price, Quantity
from nautilus_trader.portfolio.portfolio import Portfolio
from nautilus_trader.test_kit.stubs.events import TestEventStubs
from nautilus_trader.test_kit.stubs.execution import TestExecStubs

from futu_opend_nt import FutuOrderCommandIssue
from futu_opend_nt.config import FutuExecClientConfig
from futu_opend_nt.constants import FUTU_ORDER_TYPE_ABSOLUTE_LIMIT, FUTU_ORDER_TYPE_NORMAL, FUTU_POSITION_SIDE_LONG
from futu_opend_nt.factories import FutuLiveExecClientFactory
from tests.python.fake_opend import FakeOpenD, f_bytes, f_double, f_str, f_varint
from tests.python.test_adapter_gateway import LABEL, TIME, _ok, _until
from tests.python.test_execution import ACC_ID, ACCOUNT_ID, HK_INSTRUMENT, STRATEGY_ID, TRADER_ID
from tests.python.test_trade_queries import header

pytest.importorskip("futu_opend_nt._rust")

PAPER = header(env=0)


def _response(fields=b""):
    return _ok(f_bytes(1, PAPER) + fields)


def _row(status, stamp, *, filled=0, average=None, qty=100, price=300, remark="O-1", order_type=FUTU_ORDER_TYPE_NORMAL):
    return (
        f_varint(1, 1) + f_varint(2, order_type) + f_varint(3, status) + f_varint(4, 555) + f_str(5, "EX555")
        + f_str(6, "00700") + f_str(7, "TENCENT") + f_double(8, qty) + f_double(9, price)
        + f_str(10, LABEL) + f_str(11, LABEL) + f_double(12, filled)
        + (f_double(13, average) if average is not None else b"")
        + f_varint(15, 1) + f_double(16, TIME) + f_double(17, TIME + stamp) + f_str(18, remark)
    )


def _push(server, *rows):
    server.push_batch((2208, _response(f_bytes(2, row))) for row in rows)


def _position(qty, average):
    return (
        f_varint(1, 111) + f_varint(2, FUTU_POSITION_SIDE_LONG) + f_str(3, "00700") + f_str(4, "TENCENT")
        + f_double(5, qty) + f_double(6, qty) + f_double(7, average) + f_double(8, average)
        + f_double(9, qty * average) + f_double(10, 0) + f_varint(12, 1)
    )


def _install_paper_handlers(server):
    calls, orders, positions = [], [], []
    account = PAPER + f_varint(4, 1) + f_varint(7, 1) + f_varint(9, 0)
    funds = b"".join(f_double(i, x) for i, x in enumerate([90000, 100000, 100000, 0, 10000, 0, 90000], 1))
    server.handlers[2001] = lambda _: _ok(f_bytes(1, account))
    server.handlers[2101] = lambda _: _response(f_bytes(2, funds + f_varint(8, 1)))
    server.handlers[2102] = lambda _: _response(b"".join(f_bytes(2, p) for p in positions))
    server.handlers[2201] = lambda _: _response(b"".join(f_bytes(2, o) for o in orders))
    reads = []
    for endpoint in (2101, 2102, 2201):
        handler = server.handlers[endpoint]
        server.handlers[endpoint] = lambda body, key=endpoint, fn=handler: reads.append((key, body)) or fn(body)

    def record(proto, body):
        calls.append((proto, body))
        return _response(f_varint(2, 555) + f_str(3, "EX555"))

    server.handlers[2202] = lambda body: record(2202, body)
    server.handlers[2205] = lambda body: record(2205, body)
    return SimpleNamespace(calls=calls, orders=orders, positions=positions, reads=reads)


@asynccontextmanager
async def _paper():
    server = FakeOpenD().start()
    loop = asyncio.get_running_loop()
    clock = LiveClock()
    bus = MessageBus(trader_id=TRADER_ID, clock=clock)
    cache = Cache()
    cache.add_instrument(HK_INSTRUMENT)
    portfolio = Portfolio(msgbus=bus, cache=cache, clock=clock)
    engine = LiveExecutionEngine(
        loop=loop, msgbus=bus, cache=cache, clock=clock,
        config=LiveExecEngineConfig(inflight_check_interval_ms=0),
    )
    events, issues = [], []
    bus.subscribe(topic="events.order.*", handler=events.append)
    bus.subscribe(topic=FutuOrderCommandIssue.TOPIC, handler=issues.append)
    gateway = _install_paper_handlers(server)
    config = FutuExecClientConfig(
        host="127.0.0.1", port=server.port, trd_env=0, acc_id=ACC_ID, trd_market=1,
        request_timeout=2.0, reconnect_interval=0.05, unlock_pwd_md5="a" * 32,
    )
    client = FutuLiveExecClientFactory.create(
        loop=loop, name="FUTU", msgbus=bus, cache=cache, clock=clock, config=config,
    )
    try:
        engine.register_client(client)
        engine.start()
        engine.connect()
        await _until(lambda: client.is_connected)
        assert float(cache.account(ACCOUNT_ID).balance_free(HK_INSTRUMENT.quote_currency)) == 90000
        yield SimpleNamespace(
            server=server, cache=cache, clock=clock, client=client, engine=engine, events=events,
            issues=issues, bus=bus, portfolio=portfolio, **vars(gateway),
        )
    finally:
        try:
            if client.is_connected:
                engine.disconnect()
                await _until(lambda: not client.is_connected)
            engine.stop()
            await asyncio.gather(engine.get_cmd_queue_task(), engine.get_evt_queue_task())
            engine.dispose()
        finally:
            server.stop()
        assert not ({2005, 2211} & {proto for proto, _ in server.received})
        assert not client._conn.refcount and not client._lookup_tasks


async def _submit(p):
    order = TestExecStubs.limit_order(
        instrument=HK_INSTRUMENT, order_side=OrderSide.BUY, quantity=Quantity.from_int(100),
        price=Price.from_str("300.000"), client_order_id=ClientOrderId("O-1"),
        trader_id=TRADER_ID, strategy_id=STRATEGY_ID, time_in_force=TimeInForce.DAY,
    )
    p.engine.execute(SubmitOrder(TRADER_ID, STRATEGY_ID, order, UUID4(), p.clock.timestamp_ns(), client_id=p.client.id))
    await _until(lambda: p.cache.venue_order_id(order.client_order_id) == VenueOrderId("555"))
    assert p.cache.order(order.client_order_id) is order
    assert len(p.calls) == 1 and p.calls[0][0] == 2202
    assert f_bytes(2, PAPER) in p.calls[0][1] and f_str(11, "O-1") in p.calls[0][1]
    return order


def _change(p, order, *, cancel=False, qty=120, price="301.000"):
    cmd = CancelOrder if cancel else ModifyOrder
    values = {} if cancel else dict(quantity=Quantity.from_int(qty), price=Price.from_str(price), trigger_price=None)
    pending = TestEventStubs.order_pending_cancel if cancel else TestEventStubs.order_pending_update
    order.apply(pending(order))
    p.cache.update_order(order)
    p.engine.execute(cmd(
        TRADER_ID, STRATEGY_ID, order.instrument_id, order.client_order_id, order.venue_order_id,
        command_id=UUID4(), ts_init=p.clock.timestamp_ns(), client_id=p.client.id, **values,
    ))


def test_hk_paper_limit_retyped_at_acceptance_reconciles_amended_order():
    async def exercise():
        async with _paper() as p:
            order = await _submit(p)
            # A working HK paper limit can use a different OpenD order type
            # than the submitting notice. Exercise mixed timestamp precision.
            submitted = _row(2, 1.678)
            accepted = _row(5, 1, order_type=FUTU_ORDER_TYPE_ABSOLUTE_LIMIT)
            _push(p.server, submitted, accepted, accepted)
            await _until(lambda: order.status == OrderStatus.ACCEPTED)
            _change(p, order, qty=100, price="299.000")
            await _until(lambda: float(order.price) == 299)
            changed = _row(5, 2, order_type=FUTU_ORDER_TYPE_ABSOLUTE_LIMIT, price=299)
            p.orders.append(changed)
            _push(p.server, changed, submitted)
            generation = p.client._restored_generation
            p.server.drop_connections()
            await _until(lambda: p.client._restored_generation > generation)
            assert order.status == OrderStatus.ACCEPTED and float(order.price) == 299
            assert p.cache.venue_order_id(order.client_order_id) == VenueOrderId("555")
            _change(p, order, cancel=True)
            await _until(lambda: len(p.calls) == 3)
            canceled = _row(15, 3, order_type=FUTU_ORDER_TYPE_ABSOLUTE_LIMIT, price=299)
            p.orders[:] = [canceled]
            _push(p.server, changed, canceled, canceled, accepted)
            await _until(lambda: order.is_closed)
            await asyncio.gather(*p.client._lookup_tasks.values())
            assert [type(e) for e in p.events] == [OrderSubmitted, OrderAccepted, OrderUpdated, OrderCanceled]
            assert [kind for kind, _ in p.calls] == [2202, 2205, 2205]
            assert not p.issues and not p.cache.positions_open() and order.filled_qty == 0

    asyncio.run(exercise())


def test_queued_paper_order_amend_partial_fills_and_cancel():
    async def exercise():
        async with _paper() as p:
            order = await _submit(p)
            accepted = _row(5, 1)
            _push(p.server, accepted, accepted)
            await _until(lambda: order.status == OrderStatus.ACCEPTED)
            _change(p, order)
            await _until(lambda: order.quantity == 120)
            assert float(order.price) == 301
            amended = _row(5, 2, qty=120, price=301)
            first = _row(10, 3, qty=120, price=301, filled=40, average=297)
            second = _row(10, 4, qty=120, price=301, filled=60, average=298)
            # Force a duplicate of the original acceptance to arrive after
            # the command reply and before the updated broker row.
            _push(p.server, accepted, amended, first, first, second, first)
            await _until(lambda: order.filled_qty == 60)
            _change(p, order, cancel=True)
            await _until(lambda: len(p.calls) == 3)
            canceled = _row(14, 5, qty=120, price=301, filled=60, average=298)
            _push(p.server, canceled, canceled, second)
            await _until(lambda: order.is_closed)
            await asyncio.gather(*p.client._lookup_tasks.values())
            assert order.status == OrderStatus.CANCELED and order.filled_qty == 60 and order.avg_px == 298
            assert [type(e) for e in p.events] == [
                OrderSubmitted, OrderAccepted, OrderUpdated, OrderFilled, OrderFilled, OrderCanceled,
            ]
            assert [(int(e.last_qty), float(e.last_px)) for e in p.events if isinstance(e, OrderFilled)] == [
                (40, 297), (20, 300),
            ]
            assert [kind for kind, _ in p.calls] == [2202, 2205, 2205]
            assert all(f_bytes(2, PAPER) in data for _, data in p.calls)
            assert f_varint(4, 1) in p.calls[1][1] and f_double(8, 120) in p.calls[1][1]
            assert f_varint(4, 2) in p.calls[2][1] and f_varint(3, 555) in p.calls[2][1]
            assert [pos.quantity for pos in p.cache.positions_open()] == [60]
            assert not p.issues and p.engine.evt_qsize() == p.engine.cmd_qsize() == 0

    asyncio.run(exercise())


def test_paper_recovery_reconciles_only_missed_quantity_then_ignores_replay():
    async def exercise():
        async with _paper() as p:
            order = await _submit(p)
            first = _row(10, 1, filled=40, average=297)
            _push(p.server, first)
            await _until(lambda: order.filled_qty == 40)
            missed = _row(10, 2, filled=60, average=298)
            p.orders.append(missed)
            p.positions.append(_position(60, 298))
            generation = p.client._restored_generation
            p.server.drop_connections()
            await _until(lambda: p.client._restored_generation > generation)
            await _until(lambda: order.filled_qty == 60)
            assert order.avg_px == 298
            assert [pos.quantity for pos in p.cache.positions_open()] == [60]
            final = _row(11, 3, filled=100, average=298.4)
            _push(p.server, missed, first, final, final)
            await _until(lambda: order.is_closed)
            assert order.status == OrderStatus.FILLED and order.filled_qty == 100
            assert order.avg_px == pytest.approx(298.4)
            assert [pos.quantity for pos in p.cache.positions_open()] == [100]
            assert [int(e.last_qty) for e in p.events if isinstance(e, OrderFilled)] == [40, 20, 40]
            assert len(p.calls) == 1 and not p.issues
            assert sum(proto == 2008 for proto, _ in p.server.received) == 2
            for endpoint, tag in [(2101, 2), (2102, 5), (2201, 4)]:
                assert any(key == endpoint and f_varint(tag, 1) in data for key, data in p.reads)

    asyncio.run(exercise())


def test_paper_terminal_with_missing_average_recovers_fill_before_cancel(monkeypatch):
    monkeypatch.setattr("futu_opend_nt.execution._CONFIRMATION_DELAYS", (0.01, 0.02))

    async def exercise():
        async with _paper() as p:
            order = await _submit(p)
            _push(p.server, _row(10, 1, filled=40, average=297))
            await _until(lambda: order.filled_qty == 40)
            p.orders.append(_row(14, 2, filled=60, average=298))
            _push(p.server, _row(14, 2, filled=60))
            await _until(lambda: order.is_closed)
            assert order.status == OrderStatus.CANCELED and order.filled_qty == 60
            assert [type(e) for e in p.events][-2:] == [OrderFilled, OrderCanceled]
            expected = f_bytes(1, f_bytes(1, PAPER) + f_varint(4, 1))
            assert (2201, expected) in p.reads
            assert len(p.calls) == 1 and not p.issues

    asyncio.run(exercise())
