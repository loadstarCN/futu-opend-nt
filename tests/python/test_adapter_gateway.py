"""Two factory clients sharing the Rust transport on a loopback-only gateway.

The fake distinguishes live-fill messages from paper-order snapshots. It never
receives any order submission or unlock command.
"""

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.data.engine import DataEngine
from nautilus_trader.data.messages import SubscribeInstrument, UnsubscribeInstrument
from nautilus_trader.execution.messages import QueryAccount
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.events import OrderAccepted, OrderFilled
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.objects import Price, Quantity
from nautilus_trader.test_kit.stubs.events import TestEventStubs
from nautilus_trader.test_kit.stubs.execution import TestExecStubs

from futu_opend_nt import FutuFillRevision
from futu_opend_nt.config import FutuDataClientConfig, FutuExecClientConfig
from futu_opend_nt.factories import FutuLiveDataClientFactory, FutuLiveExecClientFactory
from tests.python.fake_opend import FakeOpenD, f_bytes, f_double, f_str, f_varint, static_equity_response
from tests.python.test_execution import ACC_ID, ACCOUNT_ID, HK_INSTRUMENT, STRATEGY_ID, TRADER_ID
from tests.python.test_trade_queries import header, success

pytest.importorskip("futu_opend_nt._rust")

IID = HK_INSTRUMENT.id
LABEL = "2026-01-02 09:30:00.125"
TIME = 1767317400.125


def _ok(payload):
    return f_varint(1, 0) + f_bytes(4, payload)


def _trade(sequence):
    security = f_varint(1, 1) + f_str(2, "00700")
    trade = (
        f_str(1, LABEL)
        + f_varint(2, sequence)
        + f_varint(3, 1)
        + f_double(4, 299.1234)
        + f_varint(5, 1)
        + f_double(6, 450.0)
        + f_double(12, 1.58)
    )
    return 3011, _ok(f_bytes(1, security) + f_bytes(2, trade))


def _deal(status=0, update=1, qty=1.58):
    row = (
        f_varint(1, 1)
        + f_varint(2, 9001)
        + f_str(3, "F9001")
        + f_varint(4, 555)
        + f_str(5, "EX555")
        + f_str(6, "00700")
        + f_str(7, "TENCENT")
        + f_double(8, qty)
        + f_double(9, 299.1234)
        + f_str(10, LABEL)
        + f_varint(13, 1)
        + f_double(14, TIME)
        + f_double(15, TIME + update)
        + f_varint(16, status)
        + f_varint(17, 1)
    )
    return 2218, success(f_bytes(2, row))


def _order():
    row = (
        f_varint(1, 1)
        + f_varint(2, 1)
        + f_varint(3, 5)
        + f_varint(4, 555)
        + f_str(5, "EX555")
        + f_str(6, "00700")
        + f_str(7, "TENCENT")
        + f_double(8, 100.0)
        + f_double(9, 300.0)
        + f_str(10, LABEL)
        + f_str(11, LABEL)
        + f_varint(15, 1)
        + f_double(16, TIME)
        + f_double(17, TIME)
        + f_str(18, "O-1")
    )
    return 2208, success(f_bytes(2, row))


async def _until(condition):
    async with asyncio.timeout(5):
        while not condition():
            await asyncio.sleep(0.01)


@asynccontextmanager
async def _clients(*, execution_first=False):
    server = FakeOpenD().start()
    account = header() + f_varint(4, 1) + f_varint(9, 0)
    funds = b"".join(f_double(tag, value) for tag, value in enumerate([900, 1000, 1000, 0, 100, 0, 900], 1))
    server.handlers[2001] = lambda _: _ok(f_bytes(1, account))
    server.handlers[2101] = lambda _: success(f_bytes(2, funds + f_varint(8, 1)))
    for proto in (2102, 2201, 2211):
        server.handlers[proto] = lambda _: success()

    clock = LiveClock()
    bus = MessageBus(trader_id=TRADER_ID, clock=clock)
    cache = Cache()
    cache.add_instrument(HK_INSTRUMENT)
    engine = DataEngine(msgbus=bus, cache=cache, clock=clock)
    events, reports, balances, revisions = [], [], [], []

    def on_event(event):
        events.append(event)
        order = cache.order(event.client_order_id)
        order.apply(event)
        cache.update_order(order)

    bus.register(endpoint="ExecEngine.process", handler=on_event)
    bus.register(endpoint="ExecEngine.reconcile_execution_mass_status", handler=reports.append)
    bus.register(endpoint="Portfolio.update_account", handler=balances.append)
    bus.subscribe(topic=FutuFillRevision.TOPIC, handler=revisions.append)
    settings = dict(host="127.0.0.1", port=server.port, request_timeout=2.0, reconnect_interval=0.05)
    kwargs = dict(loop=asyncio.get_running_loop(), name="FUTU", msgbus=bus, cache=cache, clock=clock)
    data = FutuLiveDataClientFactory.create(config=FutuDataClientConfig(**settings), **kwargs)
    execution = FutuLiveExecClientFactory.create(
        config=FutuExecClientConfig(**settings, trd_env=1, acc_id=ACC_ID, trd_market=1), **kwargs
    )
    try:
        for client in (execution, data) if execution_first else (data, execution):
            await client._connect()
        assert server.connection_count == 1
        assert data._conn is execution._conn and data._conn.refcount == 2
        assert float(balances[0].balances[0].free) == 900
        yield SimpleNamespace(
            server=server,
            engine=engine,
            bus=bus,
            data=data,
            execution=execution,
            cache=cache,
            events=events,
            reports=reports,
            balances=balances,
            revisions=revisions,
        )
    finally:
        try:
            await data._disconnect()
            await execution._disconnect()
        finally:
            engine.dispose()
            server.stop()
        assert data._conn.refcount == 0
        assert not data._conn.is_connected
        assert {p for p, _ in server.received} <= {1001, 1004, 2001, 2008, 2101, 2102, 2201, 2211, 3001, 3202}


def test_instrument_updates_after_reconnect_without_a_quote_subscription():
    async def exercise():
        async with _clients() as h:
            h.engine.register_client(h.data)
            updates = []
            h.bus.subscribe(topic="data.instrument.*", handler=updates.append)
            providers = h.data._instrument_provider, h.execution._instrument_provider
            assert providers[0]._limits is providers[1]._limits is h.data._conn.instrument_limits
            assert providers[0]._stock_filter_limit is providers[1]._stock_filter_limit
            args = dict(instrument_id=IID, client_id=h.data.id, venue=IID.venue, ts_init=1)
            h.server.handlers[3202] = lambda _: static_equity_response(100)
            h.engine.execute(SubscribeInstrument(command_id=UUID4(), **args))
            await _until(lambda: len(updates) == 1)
            h.server.handlers[3202] = lambda _: static_equity_response(200)
            h.server.drop_connections()
            await _until(lambda: h.data._restored_generation == 2 and h.execution._restored_generation == 2)
            assert [int(i.lot_size) for i in updates] == [100, 200]
            assert int(h.cache.instrument(IID).lot_size) == 200
            h.engine.execute(UnsubscribeInstrument(command_id=UUID4(), **args))
            assert not h.data.subscribed_instruments()
            h.server.drop_connections()
            await _until(lambda: h.data._restored_generation == 3 and h.execution._restored_generation == 3)
            requests = [p for p, _ in h.server.received]
            assert requests.count(3202) == 2 and len(updates) == 2
            assert 3001 not in requests

    asyncio.run(exercise())


@pytest.mark.parametrize("execution_first", [True, False])
def test_factory_clients_recover_together_and_stop_independently(execution_first):
    async def exercise():
        async with _clients(execution_first=execution_first) as h:
            await h.data._subscribe_trade_ticks(IID)
            h.server.push_batch([_trade(8), _trade(8)])
            await _until(lambda: h.cache.trade_tick_count(IID) == 1)
            tick = h.cache.trade_tick(IID)
            assert float(tick.price) == 299.1234
            assert float(tick.size) == 1.58

            h.server.drop_connections()
            await _until(lambda: h.data._restored_generation == 2 and h.execution._restored_generation == 2)
            assert h.server.connection_count == 1
            assert len(h.reports) == 1 and len(h.balances) == 2
            assert not h.execution._recovering
            requests = [p for p, _ in h.server.received]
            for proto in (1001, 2001, 2008, 2101, 3001):
                assert requests.count(proto) == 2
            for proto in (2102, 2201, 2211):
                assert requests.count(proto) == 1

            h.server.push_batch([_trade(8), _trade(9)])
            await _until(lambda: h.cache.trade_tick_count(IID) >= 2)
            assert str(h.cache.trade_tick(IID).trade_id) == "9"
            assert h.cache.trade_tick_count(IID) == 2
            if execution_first:
                await h.execution._disconnect()
                h.server.push_batch([_trade(10)])
                await _until(lambda: h.cache.trade_tick_count(IID) == 3)
            else:
                await h.data._disconnect()
                await _until(lambda: sum(p == 3001 for p, _ in h.server.received) == 3)
                await h.execution._update_account_state(initial=True)
                assert len(h.balances) == 3
            assert h.data._conn.refcount == 1 and h.server.connection_count == 1

    asyncio.run(exercise())


def test_interleaved_early_fill_and_revisions_reach_the_engine_once():
    async def exercise():
        async with _clients() as h:
            order = TestExecStubs.limit_order(
                instrument=HK_INSTRUMENT,
                order_side=OrderSide.BUY,
                price=Price.from_str("300.000"),
                quantity=Quantity.from_int(100),
                client_order_id=ClientOrderId("O-1"),
                trader_id=TRADER_ID,
                strategy_id=STRATEGY_ID,
            )
            # Insert the submitted state locally. The fake never accepts a place order request.
            h.cache.add_order(order)
            order.apply(TestEventStubs.order_submitted(order, account_id=ACCOUNT_ID))
            h.cache.update_order(order)
            await h.data._subscribe_trade_ticks(IID)
            changed = _deal(status=2, update=2, qty=0.31)
            corrected = _deal(status=2, update=3, qty=0.45)
            revoked = _deal(status=1, update=4, qty=0.0)
            h.server.push_batch(
                [
                    _deal(),
                    _trade(21),
                    changed,
                    _deal(),
                    _order(),
                    _order(),
                    _trade(22),
                    changed,
                    corrected,
                    corrected,
                    revoked,
                    _deal(),
                    revoked,
                ]
            )
            await _until(lambda: len(h.revisions) == 2 and h.cache.trade_tick_count(IID) == 2)
            assert [type(e) for e in h.events] == [OrderAccepted, OrderFilled]
            assert float(order.filled_qty) == 0.31
            assert float(h.events[1].last_px) == 299.1234
            assert h.events[1].trade_id.value == "9001"
            update, cancel = h.revisions
            assert update.status == "CHANGED" and float(update.quantity) == 0.45
            assert update.ts_event == 1767317403125000000
            assert cancel.status == "CANCELLED" and cancel.quantity is None
            assert update.trade_id == cancel.trade_id == h.events[1].trade_id
            assert update.client_order_id == order.client_order_id
            assert update.account_id == ACCOUNT_ID
            assert not h.execution._early_fills

    asyncio.run(exercise())


def test_query_account_via_native_command_uses_cache_unless_explicitly_refreshed():
    async def exercise():
        async with _clients() as h:
            sent = []
            reply = h.server.handlers[2101]
            h.server.handlers[2101] = lambda body: sent.append(body) or reply(body)
            for i, params in enumerate((None, {"refresh_cache": False}, {"refresh_cache": True}), 2):
                command = QueryAccount(
                    trader_id=TRADER_ID,
                    account_id=ACCOUNT_ID,
                    command_id=UUID4(),
                    ts_init=i,
                    client_id=h.execution.id,
                    params=params,
                )
                h.execution.query_account(command)
                await _until(lambda expected=i: len(h.balances) == expected)
                assert h.balances[-1].account_id == ACCOUNT_ID
                assert float(h.balances[-1].balances[0].free) == 900
            cached = f_bytes(1, f_bytes(1, header()) + f_varint(3, 1))
            forced = f_bytes(1, f_bytes(1, header()) + f_varint(2, 1) + f_varint(3, 1))
            assert sent == [cached, cached, forced]

    asyncio.run(exercise())
