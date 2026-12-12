"""Observe adapter readiness independently of the TCP connection."""

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest
from nautilus_trader.common.component import LiveClock
from nautilus_trader.model.data import BarType
from nautilus_trader.model.identifiers import ClientId

from futu_opend_nt import FutuSessionStatus
from futu_opend_nt.session import SessionMonitor
from tests.python.test_data_live import IID
from tests.python.test_data_live import Harness as DataHarness
from tests.python.test_execution import Harness as ExecutionHarness


@pytest.mark.parametrize("kind", ["data", "execution"])
def test_failed_connect_is_offline_without_logging_details_in_status(kind):
    h = DataHarness() if kind == "data" else ExecutionHarness()
    events = []
    h.msgbus.subscribe(topic=FutuSessionStatus.TOPIC, handler=events.append)
    h.client._conn.acquire = AsyncMock(side_effect=ConnectionError("example diagnostic"))
    try:
        assert h.client.session_status is None
        with pytest.raises(ConnectionError):
            h.run(h.client._connect())
        assert [(e.kind, e.state, e.generation) for e in events] == [
            (kind, "CONNECTING", None), (kind, "OFFLINE", None),
        ]
        assert h.client.session_status == events[-1]
        assert "example diagnostic" not in repr(events)
        assert all(e.ts_init > 0 and e.client_id == h.client.id for e in events)
    finally:
        h.loop.close()


def test_retries_and_broken_observers_cannot_interrupt_recovery():
    bus = MagicMock()
    bus.publish.side_effect = RuntimeError("not the gateway")
    monitor = SessionMonitor(bus, LiveClock(), ClientId("FUTU"), "execution")
    monitor.update("RECOVERING")
    monitor.update("RECOVERING")
    monitor.update("READY", 2)
    monitor.update("READY", 2)
    monitor.update("READY", 3)
    assert monitor.last.generation == 3
    assert bus.publish.call_count == 3
    for call in bus.publish.call_args_list:
        assert call.kwargs["topic"] == FutuSessionStatus.TOPIC
        assert call.kwargs["external_pub"] is False


def test_socket_changed_while_loading_instruments_does_not_signal_ready():
    h = DataHarness()
    events = []
    h.msgbus.subscribe(topic=FutuSessionStatus.TOPIC, handler=events.append)
    client = h.client
    client._conn.acquire = AsyncMock(return_value=True)
    client._conn.release = AsyncMock()
    h.rust.connection_generation.return_value = 1

    async def initialize():
        h.rust.connection_generation.return_value = 2

    client._instrument_provider.initialize = initialize
    try:
        with pytest.raises(ConnectionError, match="loading instruments"):
            h.run(client._connect())
        assert [e.state for e in events] == ["CONNECTING", "OFFLINE"]
        client._conn.release.assert_awaited_once()
        h.rust.start_push.assert_not_called()
        assert not client._acquired and not h.data
    finally:
        h.loop.close()


def test_subscriptions_degrade_on_downgrade_and_recover_when_demand_is_retired():
    h = DataHarness()
    client = h.client
    client._acquired = True
    bar = BarType.from_str(f"{IID}-2-HOUR-LAST-EXTERNAL")
    h.rust.is_connected.return_value = True
    h.rust.connection_generation.return_value = 1
    h.rust.server_version.return_value = 1005
    h.rust.get_server_build_no.return_value = 6508
    try:
        h.run(client._subscribe_bars(bar))
        h.rust.connection_generation.return_value = 2
        h.rust.server_version.return_value = 904
        h.run(client._restore_subscriptions())
        status = client.session_status
        assert (status.state, status.generation, status.incompatible_streams) == ("DEGRADED", 2, 1)
        h.run(client._unsubscribe_bars(bar))
        status = client.session_status
        assert (status.state, status.generation, status.incompatible_streams) == ("READY", 2, 0)
        h.rust.subscribe.assert_called_once()
    finally:
        h.run(h.loop.shutdown_default_executor())
        h.loop.close()


def test_replaced_connection_discarded_between_poll_and_trade_dispatch():
    h = ExecutionHarness()
    client = h.client
    h.rust.is_connected.return_value = True
    h.rust.connection_generation.return_value = 1
    client._restored_generation = 1

    async def poll():
        h.rust.connection_generation.return_value = 2
        return {"proto_id": 2208, "data": {}}

    client._poll_push = poll
    client._restore_session = AsyncMock(side_effect=asyncio.CancelledError)
    client._handle_push_order = MagicMock()
    try:
        h.run(asyncio.wait_for(client._run_push_loop(), timeout=2))
        client._handle_push_order.assert_not_called()
        client._restore_session.assert_awaited_once()
    finally:
        h.loop.close()
