"""Fresh snapshots share a request only within the exact trade session."""

import asyncio
from threading import Event
from types import SimpleNamespace
from unittest.mock import call

import pytest
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import GenerateOrderStatusReports
from nautilus_trader.model.identifiers import VenueOrderId

from futu_opend_nt import limits
from tests.python.test_execution import ACC_ID, HK_INSTRUMENT, Harness


@pytest.fixture
def h():
    h = Harness()
    h.client._trd_env = 1
    h.rust.connection_generation.return_value = 2
    h.rust.get_order_list.return_value = [h.order_push()["order"]]
    h.rust.get_order_fill_list.return_value = []
    h.rust.get_position_list.return_value = []
    try:
        yield h
    finally:
        h.run(h.client._disconnect())
        h.run(h.loop.shutdown_default_executor())
        h.loop.close()


def orders(value=True):
    return GenerateOrderStatusReports(
        instrument_id=HK_INSTRUMENT.id, start=None, end=None, open_only=False,
        command_id=UUID4(), ts_init=0, params={"refresh_cache": value},
    )


QUERIES = [
    ("generate_order_status_report", "get_order_list"),
    ("generate_order_status_reports", "get_order_list"),
    ("generate_fill_reports", "get_order_fill_list"),
    ("generate_position_status_reports", "get_position_list"),
]


@pytest.mark.parametrize("method,endpoint", QUERIES)
def test_explicit_flag_must_be_boolean_and_is_omitted_for_normal_reads(h, method, endpoint):
    cmd = SimpleNamespace(instrument_id=HK_INSTRUMENT.id, venue_order_id=VenueOrderId("555"), client_order_id=None)
    query = getattr(h.client, method)
    h.run(query(cmd))
    cmd.params = {"refresh_cache": False}
    h.run(query(cmd))
    cmd.params = {"refresh_cache": True}
    h.run(query(cmd))
    for value in (1, "yes", None):
        cmd.params = {"refresh_cache": value}
        with pytest.raises(ValueError, match="refresh_cache"):
            h.run(query(cmd))
    assert getattr(h.rust, endpoint).call_args_list == [
        call(1, ACC_ID, 1), call(1, ACC_ID, 1), call(1, ACC_ID, 1, refresh_cache=True),
    ]


@pytest.mark.parametrize("mode", ["success", "cancel_one", "replace", "cancel_all", "failure", "disconnect"])
def test_single_flight_refresh_is_cancel_safe_and_never_reuses_completed_rows(h, mode):
    entered = asyncio.Event()
    release = Event()

    def hold(*args, refresh_cache=False):
        if refresh_cache:
            h.loop.call_soon_threadsafe(entered.set)
            assert release.wait(5)
            if mode == "failure":
                raise RuntimeError("gateway failed")
        return [h.order_push()["order"]]

    h.rust.get_order_list.side_effect = hold

    async def exercise():
        tasks = [asyncio.create_task(h.client.generate_order_status_reports(orders())) for _ in range(8)]
        try:
            await asyncio.wait_for(entered.wait(), 2)
            assert len(h.client._active_refreshes) == 1
            assert h.rust.get_order_list.call_count == 1
            # Ordinary reads are not bound to the slower forced request.
            assert len(await h.client.generate_order_status_reports(orders(False))) == 1
            if mode == "replace":
                h.rust.connection_generation.return_value = 3
            elif mode == "cancel_one":
                tasks[0].cancel()
                with pytest.raises(asyncio.CancelledError):
                    await tasks[0]
            elif mode == "cancel_all":
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
            elif mode == "disconnect":
                await h.client._disconnect()
        finally:
            release.set()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        if mode in ("cancel_all", "disconnect"):
            assert all(isinstance(result, asyncio.CancelledError) for result in results)
        elif mode in ("replace", "failure"):
            assert all(isinstance(result, RuntimeError) for result in results)
        else:
            assert sum(isinstance(result, list) for result in results) == (7 if mode == "cancel_one" else 8)
        assert not h.client._active_refreshes
        assert h.rust.get_order_list.call_count == 2
        if mode != "disconnect":
            h.rust.get_order_list.side_effect = None
            h.rust.get_order_list.return_value = [h.order_push(order_id=666)["order"]]
            (report,) = await h.client.generate_order_status_reports(orders())
            assert report.venue_order_id == VenueOrderId("666")
            assert h.rust.get_order_list.call_count == 3

    h.run(exercise())


def test_canceling_the_last_waiter_stops_a_quota_blocked_refresh(h, monkeypatch):
    waiting = asyncio.Event()

    async def postpone(_):
        waiting.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(limits, "asyncio", SimpleNamespace(sleep=postpone))

    async def exercise():
        for _ in range(10):
            await h.client._query_limit.acquire(ACC_ID, "get_order_list")
        task = asyncio.create_task(h.client.generate_order_status_reports(orders()))
        await asyncio.wait_for(waiting.wait(), 2)
        assert len(await h.client.generate_order_status_reports(orders(False))) == 1
        assert await h.client.generate_position_status_reports(orders()) == []
        assert await h.client.generate_fill_reports(SimpleNamespace(
            instrument_id=HK_INSTRUMENT.id, venue_order_id=None, params={"refresh_cache": True},
        )) == []
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0)
        assert not h.client._active_refreshes
        h.rust.get_order_list.assert_called_once_with(1, ACC_ID, 1)
        h.rust.get_position_list.assert_called_once_with(1, ACC_ID, 1, refresh_cache=True)
        h.rust.get_order_fill_list.assert_called_once_with(1, ACC_ID, 1, refresh_cache=True)

    h.run(exercise())
