"""Trading dispatch is bounded by the account, the session, and the queue deadline."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace

import pytest
from nautilus_trader.model.enums import OrderStatus, TimeInForce
from nautilus_trader.model.events.order import OrderCancelRejected, OrderModifyRejected, OrderRejected

from futu_opend_nt import FutuOrderCommandIssue, execution, limits
from futu_opend_nt.config import FutuExecClientConfig
from futu_opend_nt.trade_queries import TradeQueryLimit
from tests.python.test_execution import US_INSTRUMENT, Harness
from tests.python.test_execution_boundaries import command_for


@pytest.fixture
def h():
    harness = Harness()
    harness.rust.connection_generation.return_value = 1
    try:
        yield harness
    finally:
        harness.run(harness.client._disconnect())
        harness.run(harness.loop.shutdown_default_executor())
        harness.loop.close()


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -1, 0, True, "5", None])
def test_invalid_command_deadline(value):
    with pytest.raises(ValueError, match="request_timeout"):
        FutuExecClientConfig(request_timeout=value)


@pytest.mark.parametrize("change,capacity,gap", [(False, 15, 0.02), (True, 20, 0.04)])
def test_rolling_limit_is_shared_by_account_and_operation(monkeypatch, change, capacity, gap):
    clock = [10.0]

    async def sleep(delay):
        clock[0] += delay

    monkeypatch.setattr(limits, "monotonic", lambda: clock[0])
    monkeypatch.setattr(limits, "asyncio", SimpleNamespace(sleep=sleep, Lock=asyncio.Lock, wait_for=asyncio.wait_for))

    async def exercise():
        loop = asyncio.get_running_loop()
        client = TradeQueryLimit.for_loop(loop)
        window = client.command_window(1, change=change)
        assert window is TradeQueryLimit.for_loop(loop).command_window(1, change=change)
        for i in range(capacity):
            async with window.slot(1):
                if i == 0:
                    clock[0] += 0.5  # delayed executor
                assert clock[0] == pytest.approx(10.5 + i * gap)
        with pytest.raises(ValueError, match="rate limit"):
            async with window.slot(1):
                pytest.fail("an exhausted window may not send")
        for other in [client.command_window(2, change=change), client.command_window(1, change=not change)]:
            async with other.slot(1):
                pass
        clock[0] = 40.49
        with pytest.raises(ValueError, match="rate limit"):
            async with window.slot(1):
                pass
        clock[0] = 40.5
        async with window.slot(1):
            pass
        with pytest.raises(ValueError, match="dispatch deadline"):
            async with window.slot(gap / 2):
                pass

    asyncio.run(exercise())


def test_failed_validation_does_not_burn_budget():
    async def exercise():
        window = limits.CommandWindow(1, 5)
        with pytest.raises(ValueError, match="withdrawn"):
            async with window.slot(1):
                raise ValueError("withdrawn")
        async with window.slot(1):
            with pytest.raises(ValueError, match="dispatch deadline"):
                async with window.slot(0.01):
                    pass

    asyncio.run(exercise())


def test_call_in_progress_does_not_hold_up_a_second_write():
    async def exercise():
        window = limits.CommandWindow(2, 0.02)
        loop = asyncio.get_running_loop()
        entered = asyncio.Event()
        release = Event()

        def hold():
            loop.call_soon_threadsafe(entered.set)
            return release.wait(5)

        first = asyncio.create_task(window.dispatch(2, lambda: hold))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            assert await window.dispatch(2, lambda: lambda: 42) == 42
            assert not first.done()
        finally:
            release.set()
            assert await first

    asyncio.run(exercise())


@pytest.mark.parametrize("op", ["submit", "modify", "cancel"])
@pytest.mark.parametrize("reason", ["generation", "account", "recover", "market", "shutdown", "task_cancel"])
def test_blocked_executor_cannot_move_a_write_to_another_session(h, op, reason):
    order = h.add_limit_order(submitted=op != "submit")
    if op != "submit":
        h.accept(order)
        (h.pending_update if op == "modify" else h.pending_cancel)(order)
    notices = []
    h.msgbus.subscribe(topic=FutuOrderCommandIssue.TOPIC, handler=notices.append)

    async def exercise():
        h.loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
        release = Event()
        held = h.loop.run_in_executor(None, release.wait, 5)
        try:
            cmd = command_for(order, order=order)
            task = asyncio.create_task(getattr(h.client, f"_{op}_order")(cmd))
            await asyncio.sleep(0)
            assert not task.done()
            if reason == "generation":
                h.rust.connection_generation.return_value = 2
            elif reason == "account":
                h.client._acc_id += 1
            elif reason == "recover":
                h.client._recovering = True
            elif reason == "market":
                h.client._trd_market_auth_list = []
            elif reason == "shutdown":
                await h.client._disconnect()
            else:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
        finally:
            release.set()
            await held
        if reason != "task_cancel":
            await task
        await asyncio.to_thread(lambda: None)  # flush the single worker

    h.run(exercise())
    h.rust.place_order.assert_not_called()
    h.rust.modify_order.assert_not_called()
    assert not h.client._pending_edits and not h.client._pending_cancels
    assert not h.client._lookup_tasks
    if reason == "task_cancel":
        assert [(it.operation, it.outcome) for it in notices] == [(op, "NOT_SENT")]
        assert order.status == (OrderStatus.REJECTED if op == "submit" else OrderStatus.ACCEPTED)
    elif reason != "shutdown":
        cls = {"submit": OrderRejected, "modify": OrderModifyRejected, "cancel": OrderCancelRejected}[op]
        assert len(h.events_of(cls)) == 1


def test_worker_deadline_expiring_does_not_send_after_queue_drains():
    async def exercise():
        loop = asyncio.get_running_loop()
        loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
        release = Event()
        held = loop.run_in_executor(None, release.wait, 4)
        sent = []
        window = limits.CommandWindow(2, 0.01)
        try:
            with pytest.raises(ValueError, match="deadline"):
                await window.dispatch(0.02, lambda: lambda: sent.append(True))
        finally:
            release.set()
            await held
        await asyncio.to_thread(lambda: None)
        assert not sent

    asyncio.run(exercise())


def test_cancelled_caller_after_send_looks_up_order_without_resend(h, monkeypatch):
    monkeypatch.setattr(execution, "_CONFIRMATION_DELAYS", (0.01,))
    order = h.add_limit_order(submitted=False)
    h.rust.get_order_list.return_value = [h.order_push(remark=order.client_order_id.value)["order"]]
    entered = asyncio.Event()
    release = Event()

    def place(*args):
        h.loop.call_soon_threadsafe(entered.set)
        assert release.wait(4)
        return {"order_id": 555}

    async def exercise():
        h.rust.place_order.side_effect = place
        task = asyncio.create_task(h.client._submit_order(command_for(order, order=order)))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert h.client._lookup_tasks
        finally:
            release.set()
        await asyncio.gather(*h.client._lookup_tasks.values())

    h.run(exercise())
    assert order.status == OrderStatus.ACCEPTED
    h.rust.place_order.assert_called_once()
    h.rust.get_order_list.assert_called_once()


@pytest.mark.parametrize("tag", ["FUTU_RTH:1", "FUTU_SESSION:ALL", "FUTU_SESSION:ETH", "FUTU_SESSION:OVERNIGHT"])
def test_us_simulation_rejects_extended_hours_before_sending(h, tag):
    order = h.add_limit_order(instrument=US_INSTRUMENT, submitted=False, time_in_force=TimeInForce.DAY, tags=[tag])
    h.run(h.client._submit_order(command_for(order, order=order)))
    h.rust.place_order.assert_not_called()
    assert "extended hours" in h.events_of(OrderRejected)[0].reason


@pytest.mark.parametrize(("env", "tag", "session"), [(0, "RTH", 1), (1, "ETH", 2), (1, "ALL", 3), (1, "OVERNIGHT", 4)])
def test_explicit_us_session_reaches_only_the_mocked_order_method(h, env, tag, session):
    h.client._trd_env = env
    h.rust.server_version.return_value = 1005
    order = h.add_limit_order(
        instrument=US_INSTRUMENT, submitted=False, time_in_force=TimeInForce.DAY, tags=[f"FUTU_SESSION:{tag}"],
    )
    h.run(h.client._submit_order(command_for(order, order=order)))
    h.rust.place_order.assert_called_once()
    args, kwargs = h.rust.place_order.call_args
    assert args[0] == env and args[11] is None
    assert kwargs["session"] == session
    h.rust.get_server_build_no.assert_not_called()


@pytest.mark.parametrize(("version", "build", "supported"), [
    (None, 5418, False), (903, 5418, False), (904, 5407, False), (904, 5408, True), (904, 5418, True),
    (904, TimeoutError("unknown"), False), (904, None, False),
])
def test_session_build_is_checked_before_dispatch(h, version, build, supported):
    h.rust.server_version.return_value = version
    h.rust.get_server_build_no.side_effect = [build]
    order = h.add_limit_order(instrument=US_INSTRUMENT, submitted=False, tags=["FUTU_SESSION:RTH"])
    h.run(h.client._submit_order(command_for(order, order=order)))
    assert h.rust.get_server_build_no.call_count == int(version == 904)
    assert h.rust.place_order.call_count == int(supported)
    assert (order.status == OrderStatus.REJECTED) == (not supported)
    h.rust.get_order_list.assert_not_called()


def test_session_build_lookup_cannot_move_an_order_to_a_new_socket(h):
    h.rust.server_version.return_value = 904

    def reconnect(**kwargs):
        h.rust.connection_generation.return_value = 2
        return 5418

    h.rust.get_server_build_no.side_effect = reconnect
    order = h.add_limit_order(instrument=US_INSTRUMENT, submitted=False, tags=["FUTU_SESSION:RTH"])
    h.run(h.client._submit_order(command_for(order, order=order)))
    h.rust.place_order.assert_not_called()
    assert "session changed" in h.events_of(OrderRejected)[0].reason


def test_cancel_during_ambiguous_submit_lookup_keeps_bounded_read_only_confirmation(h, monkeypatch):
    monkeypatch.setattr(execution, "_CONFIRMATION_DELAYS", (0.01,))
    order = h.add_limit_order(submitted=False)
    h.rust.place_order.side_effect = TimeoutError("write acknowledged too late")
    entered = asyncio.Event()
    release = Event()

    def query(*args):
        if h.rust.get_order_list.call_count == 1:
            h.loop.call_soon_threadsafe(entered.set)
            assert release.wait(5)
            return []
        return [h.order_push(remark=order.client_order_id.value)["order"]]

    async def exercise():
        h.rust.get_order_list.side_effect = query
        submit = asyncio.create_task(h.client._submit_order(command_for(order, order=order)))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            submit.cancel()
            with pytest.raises(asyncio.CancelledError):
                await submit
            assert order.status == OrderStatus.SUBMITTED and h.client._lookup_tasks
        finally:
            release.set()
        await asyncio.gather(*h.client._lookup_tasks.values())

    h.run(exercise())
    assert order.status == OrderStatus.ACCEPTED
    assert h.rust.place_order.call_count == 1 and h.rust.get_order_list.call_count == 2


@pytest.mark.parametrize("op", ["modify", "cancel"])
def test_change_canceled_before_original_submit_ack_is_not_dispatched(h, op):
    order = h.add_limit_order()
    (h.pending_update if op == "modify" else h.pending_cancel)(order)
    key = order.client_order_id.value
    h.client._submission_ready[key] = asyncio.Event()
    issues = []
    h.msgbus.subscribe(topic=FutuOrderCommandIssue.TOPIC, handler=issues.append)

    async def exercise():
        task = asyncio.create_task(getattr(h.client, f"_{op}_order")(command_for(order)))
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        h.client._handle_push_order(h.order_push(remark=key))

    h.run(exercise())
    assert [(issue.operation, issue.outcome) for issue in issues] == [(op, "NOT_SENT")]
    assert order.status == OrderStatus.ACCEPTED and not h.client._lookup_tasks
    h.rust.modify_order.assert_not_called()


@pytest.mark.parametrize("op", ["modify", "cancel"])
def test_change_canceled_during_write_keeps_only_read_only_lookups(h, op, monkeypatch):
    monkeypatch.setattr(execution, "_CONFIRMATION_DELAYS", (0.01,))
    order = h.add_limit_order()
    h.accept(order)
    (h.pending_update if op == "modify" else h.pending_cancel)(order)
    entered = asyncio.Event()
    release = Event()

    def send(*args):
        h.loop.call_soon_threadsafe(entered.set)
        assert release.wait(5)

    async def exercise():
        h.rust.modify_order.side_effect = send
        h.rust.get_order_list.return_value = [h.order_push(status=5 if op == "modify" else 15, price=301)["order"]]
        task = asyncio.create_task(getattr(h.client, f"_{op}_order")(command_for(order)))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert h.client._lookup_tasks
        finally:
            release.set()
        await asyncio.gather(*h.client._lookup_tasks.values())

    h.run(exercise())
    h.rust.modify_order.assert_called_once()
    h.rust.get_order_list.assert_called_once()
    assert not h.client._pending_cancels and not h.client._pending_edits
    if op == "modify":
        assert order.status == OrderStatus.ACCEPTED and float(order.price) == 301
    else:
        assert order.status == OrderStatus.CANCELED
