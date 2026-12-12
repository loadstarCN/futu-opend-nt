"""Balance query routing, quota and refresh races without broker access."""

import asyncio
from threading import Event
from types import SimpleNamespace
from unittest.mock import call

import pytest
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import QueryAccount
from nautilus_trader.model.identifiers import AccountId, ClientId, TraderId

from futu_opend_nt import execution, limits
from futu_opend_nt.trade_queries import TradeQueryLimit
from tests.python.test_execution import ACC_ID, ACCOUNT_ID, TRADER_ID, Harness


@pytest.fixture
def h():
    h = Harness()
    h.rust.connection_generation.return_value = 5
    h.rust.get_funds.return_value = dict(cash=900, currency=1)
    h.client._acquired = True
    h.client._restored_generation = 5
    h.client._push_channel_id = 43
    try:
        yield h
    finally:
        h.run(h.client._disconnect())
        h.run(h.loop.shutdown_default_executor())
        h.loop.close()


def command(**changes):
    kwargs = dict(trader_id=TRADER_ID, account_id=ACCOUNT_ID, command_id=UUID4(), ts_init=1)
    return QueryAccount(**(kwargs | changes))


@pytest.mark.parametrize(
    "change",
    [
        dict(trader_id=TraderId("OTHER-002")),
        dict(account_id=AccountId("FUTU-111")),
        dict(client_id=ClientId("OTHER")),
        dict(params={"refresh_cache": 1}),
        dict(params={"refresh_cache": "false"}),
    ],
)
def test_misrouted_or_invalid_queries_never_request_funds(h, change):
    with pytest.raises(ValueError, match="QueryAccount"):
        h.run(h.client._query_account(command(**change)))
    assert not h.account_states
    h.rust.get_funds.assert_not_called()


@pytest.mark.parametrize("attr,value", [("_recovering", True), ("_acquired", False), ("_restored_generation", 4)])
def test_recovering_sessions_do_not_process_account_commands(h, attr, value):
    setattr(h.client, attr, value)
    h.run(h.client._query_account(command()))
    h.rust.get_funds.assert_not_called()
    assert not h.account_states


def test_forced_refresh_quota_is_shared_by_account_in_an_event_loop(h, monkeypatch):
    now = 0.0
    delays = []

    async def pause(seconds):
        nonlocal now
        delays.append(seconds)
        now += seconds

    monkeypatch.setattr(limits, "monotonic", lambda: now)
    monkeypatch.setattr(execution, "asyncio", SimpleNamespace(sleep=pause, to_thread=asyncio.to_thread))
    other = TradeQueryLimit.for_loop(h.loop)
    for _ in range(10):
        h.run(other.acquire(ACC_ID, "get_funds"))
    now = 3.25
    h.run(h.client._query_account(command()))
    h.run(other.acquire(ACC_ID + 1, "get_funds"))
    h.run(other.acquire(ACC_ID, "get_order_fee"))
    assert not delays
    h.run(h.client._query_account(command(params={"refresh_cache": True})))
    assert delays == [26.75]
    assert h.rust.get_funds.call_args_list == [call(0, ACC_ID, 1, 1), call(0, ACC_ID, 1, 1, refresh_cache=True)]
    assert len(h.account_states) == 2


@pytest.mark.parametrize("outcome", ["cancel", "new_socket", "new_channel"])
def test_cached_queries_pass_a_quota_wait_and_stale_forced_read_is_dropped(h, monkeypatch, outcome):
    waiting, resume = asyncio.Event(), asyncio.Event()

    async def pause(delay):
        waiting.set()
        await resume.wait()

    monkeypatch.setattr(execution, "asyncio", SimpleNamespace(sleep=pause, to_thread=asyncio.to_thread))

    async def exercise():
        for _ in range(10):
            await h.client._query_limit.acquire(ACC_ID, "get_funds")
        task = asyncio.create_task(h.client._query_account(command(params={"refresh_cache": True})))
        try:
            await asyncio.wait_for(waiting.wait(), 2)
            await asyncio.wait_for(h.client._query_account(command()), 2)
            if outcome == "cancel":
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            else:
                if outcome == "new_socket":
                    h.rust.connection_generation.return_value = 6
                else:
                    h.client._push_channel_id += 1
                resume.set()
                await asyncio.wait_for(task, 2)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    h.run(exercise())
    h.rust.get_funds.assert_called_once_with(0, ACC_ID, 1, 1)
    assert len(h.account_states) == 1


@pytest.mark.parametrize("first_fails", [False, True])
def test_a_push_during_a_balance_read_schedules_exactly_one_follow_up(h, monkeypatch, first_fails):
    monkeypatch.setattr(execution, "_ACCOUNT_REFRESH_DEBOUNCE_SECS", 0)
    started, resume = Event(), Event()

    def balance(*args):
        if not started.is_set():
            started.set()
            assert resume.wait(3)
            if first_fails:
                raise RuntimeError("balance unavailable")
            return dict(cash=900, currency=1)
        return dict(cash=1000, currency=1)

    h.rust.get_funds.side_effect = balance

    async def exercise():
        for _ in range(5):
            h.client._schedule_account_refresh()
        task = h.client._refresh_task
        try:
            assert await asyncio.to_thread(started.wait, 2)
            for _ in range(5):
                h.client._schedule_account_refresh()
            assert h.client._refresh_task is task
        finally:
            resume.set()
        await asyncio.wait_for(task, 3)

    h.run(exercise())
    assert h.rust.get_funds.call_count == 2
    assert [float(s.balances[0].total) for s in h.account_states] == ([1000] if first_fails else [900, 1000])


def test_periodic_and_explicit_reads_publish_in_request_order(h):
    entered, resume = Event(), Event()

    def response(*args, **kwargs):
        if kwargs.get("refresh_cache"):
            return dict(currency=1, cash=950)
        entered.set()
        assert resume.wait(3)
        return dict(currency=1, cash=900)

    h.rust.get_funds.side_effect = response

    async def exercise():
        scheduled = asyncio.create_task(h.client._update_account_state())
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            explicit = asyncio.create_task(h.client._query_account(command(params={"refresh_cache": True})))
            await asyncio.sleep(0)
            assert not explicit.done()
            assert h.rust.get_funds.call_count == 1
        finally:
            resume.set()
        await asyncio.wait_for(asyncio.gather(scheduled, explicit), 3)

    h.run(exercise())
    assert [float(s.balances[0].total) for s in h.account_states] == [900, 950]
