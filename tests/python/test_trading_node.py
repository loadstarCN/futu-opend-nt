"""Drive the public example through a real node, isolated from every external gateway."""

import asyncio
import subprocess
import sys
from pathlib import Path

from msgspec.structs import replace
from nautilus_trader.live.node import TradingNode
from nautilus_trader.model.enums import OrderSide, OrderStatus, TimeInForce

from examples.full_example import INSTRUMENT, QuoteObserver, node_config
from futu_opend_nt import FutuLiveDataClientFactory, FutuLiveExecClientFactory, FutuSessionStatus
from futu_opend_nt.factories import _shared_managers
from tests.python.fake_opend import FakeOpenD, f_bytes, f_double, f_varint, static_equity_response
from tests.python.test_adapter_gateway import TIME, _until
from tests.python.test_data_requests import response
from tests.python.test_execution import ACCOUNT_ID
from tests.python.test_simulated_gateway import PAPER, _install_paper_handlers, _position, _push, _row


class Consumer(QuoteObserver):
    def __init__(self):
        super().__init__()
        self.bids = []
        self.fills = []

    def on_quote_tick(self, tick):
        self.bids.append(float(tick.bid_price))

    def on_order_filled(self, event):
        self.fills.append(int(event.last_qty))


def _book(index):
    def level(price):
        return f_double(1, price) + f_varint(2, 300) + f_varint(3, 1)

    return response(
        f_bytes(2, level(301 + index)) + f_bytes(3, level(300 + index))
        + f_double(5, TIME + index) + f_double(7, TIME + index),
    )


def _config(server):
    base = node_config()
    settings = dict(host="127.0.0.1", port=server.port, request_timeout=2.0, reconnect_interval=0.05)
    data = replace(base.data_clients["FUTU"], **settings)
    execution = replace(base.exec_clients["FUTU"], **settings)
    assert execution.trd_env == 0 and server.port > 0
    return replace(
        base, data_clients={"FUTU": data}, exec_clients={"FUTU": execution},
        timeout_connection=5.0, timeout_reconciliation=5.0, timeout_portfolio=5.0,
        timeout_disconnection=5.0, timeout_post_stop=0.1, timeout_shutdown=2.0,
    )


async def _exercise(node, strategy, server, gateway, manager):
    changes = []
    node.kernel.msgbus.subscribe(topic=FutuSessionStatus.TOPIC, handler=changes.append)

    def ready(generation):
        return {s.kind for s in changes if s.state == "READY" and s.generation == generation} == {"data", "execution"}

    def count(protocol):
        return sum(proto == protocol for proto, _ in server.received)

    async def quote(index):
        await _until(lambda: count(3001) == index + 1 and count(2008) == index + 1)
        await _until(lambda: ready(index + 1))
        assert manager.refcount == 2 and server.connection_count == 1
        server.push(3013, _book(index))
        await _until(lambda: len(strategy.bids) > index)
        assert strategy.bids == [300 + i for i in range(index + 1)]

    run = asyncio.create_task(node.run_async())
    try:
        await _until(lambda: strategy.is_running)
        await quote(0)
        instrument = node.cache.instrument(INSTRUMENT)
        assert node.cache.account(ACCOUNT_ID).balance_free(instrument.quote_currency).as_double() == 90000
        order = strategy.order_factory.limit(
            INSTRUMENT, OrderSide.BUY, instrument.make_qty(100), instrument.make_price(300),
            time_in_force=TimeInForce.DAY,
        )
        strategy.submit_order(order)
        await _until(lambda: len(gateway.calls) == 1 or order.is_closed)
        assert not order.is_closed, order.events
        remark = order.client_order_id.value
        accepted = _row(5, 1, remark=remark)
        _push(server, accepted)
        await _until(lambda: order.status == OrderStatus.ACCEPTED)
        first = _row(10, 2, filled=40, average=297, remark=remark)
        _push(server, first)
        await _until(lambda: order.filled_qty == 40)

        # A missed fill is available only in the new snapshot. The next
        # reconnection repeats the snapshot, followed by delayed pushes.
        missed = _row(10, 3, filled=60, average=298, remark=remark)
        gateway.orders.append(missed)
        gateway.positions.append(_position(60, 298))
        for index in (1, 2):
            before = count(2102)
            server.drop_connections()
            await quote(index)
            assert count(2102) > before
            await _until(lambda: order.filled_qty == 60)
            _push(server, missed, first)
            assert count(1001) == index + 1
        strategy.cancel_order(order)
        await _until(lambda: len(gateway.calls) == 2)
        canceled = _row(14, 4, filled=60, average=298, remark=remark)
        gateway.orders[:] = [canceled]
        _push(server, canceled, canceled, missed)
        await _until(lambda: order.is_closed)
        assert order.status == OrderStatus.CANCELED and order.avg_px == 298
        assert strategy.fills == [40, 20]
        assert [p.quantity for p in node.cache.positions_open()] == [60]
        assert [proto for proto, _ in gateway.calls] == [2202, 2205]
        assert all(f_bytes(2, PAPER) in body for _, body in gateway.calls)
    finally:
        if node.is_running():
            await node.stop_async()
        await asyncio.wait_for(run, timeout=10)
    await _until(lambda: server.connection_count == 0)
    assert not manager.refcount and not manager.is_connected
    assert not count(2005) and not count(2211)
    for kind in ("data", "execution"):
        assert [s.state for s in changes if s.kind == kind] == [
            "CONNECTING", "READY", "RECOVERING", "READY", "RECOVERING", "READY", "OFFLINE",
        ]


def _main():
    server = FakeOpenD().start()
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        gateway = _install_paper_handlers(server)
        server.handlers[3202] = lambda _: static_equity_response(100)
        node = TradingNode(config=_config(server), loop=loop)
        try:
            node.add_data_client_factory("FUTU", FutuLiveDataClientFactory)
            node.add_exec_client_factory("FUTU", FutuLiveExecClientFactory)
            strategy = Consumer()
            node.trader.add_strategy(strategy)
            node.build()
            # Check the effective transport before starting either client.
            manager, = _shared_managers.values()
            if (manager.host, manager.port) != ("127.0.0.1", server.port):
                raise AssertionError("Only the in-process test server is allowed")
            loop.run_until_complete(_exercise(node, strategy, server, gateway, manager))
        finally:
            node.dispose()
    finally:
        server.stop()
        if not loop.is_closed():
            loop.close()


def test_node_example_uses_one_connection_and_reconciles_before_cancel():
    # A TradingNode owns signal handlers, logging and its event loop.
    result = subprocess.run(
        [sys.executable, "-W", "error::RuntimeWarning", "-m", "tests.python.test_trading_node"],
        cwd=Path(__file__).resolve().parents[2], capture_output=True, timeout=60,
    )
    output = (result.stdout + result.stderr).decode(errors="replace")
    assert result.returncode == 0, output
    assert "Task was destroyed" not in output and "never awaited" not in output, output


if __name__ == "__main__":
    _main()
