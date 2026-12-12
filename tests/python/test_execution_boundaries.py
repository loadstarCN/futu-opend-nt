"""Check account, command and venue identity before touching the trade transport."""

import asyncio
from threading import Event
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.events.order import OrderAccepted, OrderCanceled, OrderCancelRejected, OrderModifyRejected
from nautilus_trader.model.identifiers import AccountId, ClientId, StrategyId, TraderId, VenueOrderId
from nautilus_trader.model.objects import Price, Quantity
from nautilus_trader.test_kit.stubs.events import TestEventStubs

from futu_opend_nt import FutuOrderCommandIssue, execution
from futu_opend_nt.config import FutuExecClientConfig
from futu_opend_nt.constants import FUTU_ORDER_STATUS_CANCELLED_ALL
from tests.python.test_execution import HK_INSTRUMENT, STRATEGY_ID, TRADER_ID, US_INSTRUMENT, Harness


@pytest.fixture
def h():
    harness = Harness(unlock_pwd_md5="a" * 32)
    try:
        yield harness
    finally:
        harness.run(harness.client._disconnect())
        harness.run(harness.loop.shutdown_default_executor())
        harness.loop.close()


@pytest.mark.parametrize("env", [True, False, 1.0, "1", -1, 2, None])
def test_trading_environment_requires_an_explicit_integer(env):
    with pytest.raises(ValueError, match="trd_env"):
        FutuExecClientConfig(trd_env=env)


@pytest.mark.parametrize("key,value", [
    ("acc_id", None), ("acc_id", False), ("acc_id", -1), ("acc_id", 2**64),
    ("trd_market", True), ("trd_market", 0), ("trd_market", 2**31),
])
def test_invalid_account_or_market_is_never_an_automatic_selection(key, value):
    with pytest.raises(ValueError, match=key):
        FutuExecClientConfig(**{key: value})


def test_paper_session_never_unlocks_even_if_a_password_is_configured(h):
    h.run(h.client._unlock_if_configured())
    h.rust.unlock_trade.assert_not_called()


def test_explicit_live_unlock_does_not_expose_credential_in_logs_or_errors(h):
    secret = "a" * 32
    h.client._trd_env = 1
    assert secret not in str(h.client._config)
    assert secret not in repr(h.client._config)
    h.run(h.client._unlock_if_configured())
    h.rust.unlock_trade.assert_called_once_with(True, secret, 1)
    h.rust.unlock_trade.side_effect = RuntimeError("invalid password " + secret)
    with pytest.raises(RuntimeError, match="unlock") as error:
        h.run(h.client._unlock_if_configured())
    assert secret not in str(error.value)


@pytest.mark.parametrize("credential", ["", "not-a-digest", "x" * 32])
def test_optional_live_unlock_only_sends_a_valid_digest(credential):
    h = Harness(unlock_pwd_md5=credential)
    try:
        h.client._trd_env = 1
        if credential:
            with pytest.raises(ValueError, match="unlock_pwd_md5"):
                h.run(h.client._unlock_if_configured())
        else:
            h.run(h.client._unlock_if_configured())
        h.rust.unlock_trade.assert_not_called()
    finally:
        h.run(h.loop.shutdown_default_executor())
        h.loop.close()


def command_for(order, /, **changes):
    fields = dict(
        trader_id=TRADER_ID, strategy_id=STRATEGY_ID, client_id=ClientId("FUTU"),
        client_order_id=order.client_order_id, instrument_id=order.instrument_id, venue_order_id=order.venue_order_id,
        price=Price.from_str("301.000"), quantity=None, trigger_price=None,
    )
    return SimpleNamespace(**(fields | changes))


def foreign_order(h, cid="O-OTHER"):
    order = h.add_limit_order(client_order_id=cid, submitted=False)
    other = AccountId("FUTU-9999")
    order.apply(TestEventStubs.order_submitted(order, account_id=other))
    order.apply(TestEventStubs.order_accepted(order, account_id=other, venue_order_id=VenueOrderId("111")))
    h.cache.update_order(order)
    return order


@pytest.mark.parametrize("field,value", [
    ("trader_id", TraderId("DIFFERENT-001")), ("strategy_id", StrategyId("S-999")),
    ("instrument_id", US_INSTRUMENT.id), ("client_id", ClientId("OTHER")),
])
@pytest.mark.parametrize("op", ["submit", "modify", "cancel"])
def test_misrouted_command_cannot_affect_an_order_in_the_shared_cache(h, field, value, op):
    order = h.add_limit_order(submitted=op != "submit")
    if op != "submit":
        h.accept(order)
    command = command_for(order, order=order, **{field: value})
    h.run(getattr(h.client, f"_{op}_order")(command))
    h.rust.place_order.assert_not_called()
    h.rust.modify_order.assert_not_called()
    assert not h.events


def test_same_strategy_and_symbol_on_another_account_are_not_ours(h):
    order = foreign_order(h)
    command = command_for(order)
    h.run(h.client._modify_order(command))
    h.run(h.client._cancel_order(command))
    h.run(h.client._cancel_all_orders(command))
    h.client._handle_push_order(h.order_push(order_id=111, price=310))
    h.client._handle_push_fill(h.fill_push(order_id=111))
    h.rust.modify_order.assert_not_called()
    assert order.status == OrderStatus.ACCEPTED and not h.events


def test_unindexed_foreign_remark_cannot_claim_a_local_order(h):
    order = foreign_order(h)
    h.client._handle_push_order(h.order_push(order_id=999, remark=order.client_order_id.value, price=310))
    assert not h.events
    assert h.cache.client_order_id(VenueOrderId("999")) is None


def test_unsubmitted_order_is_not_discovered_via_an_external_remark(h):
    order = h.add_limit_order(submitted=False)
    h.client._handle_push_order(h.order_push(remark=order.client_order_id.value))
    assert not h.events and h.cache.venue_order_id(order.client_order_id) is None


@pytest.mark.parametrize("op", ["modify", "cancel"])
def test_unverified_venue_id_in_command_is_never_the_only_authority(h, op):
    issues = []
    h.msgbus.subscribe(topic=FutuOrderCommandIssue.TOPIC, handler=issues.append)
    order = h.add_limit_order()
    getattr(h, "pending_update" if op == "modify" else "pending_cancel")(order)
    cmd = command_for(order, venue_order_id=VenueOrderId("987"))
    h.run(getattr(h.client, f"_{op}_order")(cmd))
    h.rust.modify_order.assert_not_called()
    (issue,) = issues
    assert issue.client_order_id == order.client_order_id and issue.venue_order_id is None
    assert issue.operation == op and issue.outcome == "NOT_SENT"
    assert not h.events
    h.client._handle_push_order(h.order_push(remark=order.client_order_id.value))
    assert order.status == OrderStatus.ACCEPTED
    assert [type(e) for e in h.events] == [OrderAccepted]
    h.rust.modify_order.assert_not_called()


@pytest.mark.parametrize("price,qty,trigger", [
    ("0.000", None, None), ("-2.000", None, None), (None, 0, None), (None, 30, "300.000"),
])
def test_invalid_ordinary_amendment_cannot_change_the_wire_order(h, price, qty, trigger):
    order = h.add_limit_order()
    h.accept(order)
    h.pending_update(order)
    command = command_for(
        order, price=Price.from_str(price) if price else None,
        quantity=Quantity.from_int(qty) if qty is not None else None,
        trigger_price=Price.from_str(trigger) if trigger else None,
    )
    h.run(h.client._modify_order(command))
    h.rust.modify_order.assert_not_called()
    assert len(h.events_of(OrderModifyRejected)) == 1
    assert order.status == OrderStatus.ACCEPTED


def test_batch_cancellation_honors_both_envelope_and_individual_identity(h):
    hk = h.add_limit_order()
    h.accept(hk)
    us = h.add_limit_order(client_order_id="O-US", instrument=US_INSTRUMENT)
    h.accept(us, "222")
    batch = SimpleNamespace(
        instrument_id=HK_INSTRUMENT.id, strategy_id=STRATEGY_ID, trader_id=TRADER_ID,
        cancels=[command_for(us), command_for(hk), command_for(hk)],
    )
    h.run(h.client._batch_cancel_orders(batch))
    assert [call.args[3] for call in h.rust.modify_order.call_args_list] == [555]


@pytest.mark.parametrize("op", ["modify", "cancel"])
@pytest.mark.parametrize("resolution", ["reply", "push", "different_session", "disconnect", "closed", "rejected"])
def test_change_before_first_ack_waits_for_trusted_mapping(h, op, resolution):
    order = h.add_limit_order(submitted=False)
    entered, release = Event(), Event()
    h.rust.connection_generation.return_value = 1
    issues = []
    h.msgbus.subscribe(topic=FutuOrderCommandIssue.TOPIC, handler=issues.append)

    def slow_submit(*args):
        entered.set()
        assert release.wait(4)
        if resolution == "rejected":
            raise RuntimeError("rejected")
        return {"order_id": 555}

    async def exercise():
        h.rust.place_order.side_effect = slow_submit
        submit = asyncio.create_task(h.client._submit_order(command_for(order, order=order)))
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            getattr(h, "pending_update" if op == "modify" else "pending_cancel")(order)
            change = asyncio.create_task(getattr(h.client, f"_{op}_order")(command_for(order)))
            await asyncio.sleep(0)
            h.rust.modify_order.assert_not_called()
            if resolution == "push":
                h.client._handle_push_order(h.order_push(remark=order.client_order_id.value))
                await asyncio.wait_for(change, timeout=2)
                h.rust.modify_order.assert_called_once()
            elif resolution == "different_session":
                h.rust.connection_generation.return_value = 2
            elif resolution == "disconnect":
                await h.client._disconnect()
            elif resolution == "closed":
                h.client._handle_push_order(h.order_push(
                    remark=order.client_order_id.value, status=FUTU_ORDER_STATUS_CANCELLED_ALL,
                ))
        finally:
            release.set()
        await asyncio.gather(submit, change)

    h.run(exercise())
    assert not h.client._submission_ready
    if resolution in ("reply", "push"):
        assert h.rust.modify_order.call_count == 1 and h.rust.modify_order.call_args.args[3] == 555
        assert not issues
    else:
        h.rust.modify_order.assert_not_called()
        if resolution in ("different_session", "disconnect"):
            assert [(item.operation, item.outcome) for item in issues] == [(op, "NOT_SENT")]
        else:
            assert order.is_closed


@pytest.mark.parametrize("op", ["submit", "modify", "cancel"])
def test_exhausted_queries_surface_one_unknown_notice_without_retrying_the_write(h, monkeypatch, op):
    monkeypatch.setattr(execution, "_CONFIRMATION_DELAYS", (0.0, 0.0))
    issues = []
    h.msgbus.subscribe(topic=FutuOrderCommandIssue.TOPIC, handler=issues.append)
    order = h.add_limit_order(submitted=op != "submit")
    if op != "submit":
        h.accept(order)
        getattr(h, "pending_update" if op == "modify" else "pending_cancel")(order)
    wire = h.rust.place_order if op == "submit" else h.rust.modify_order
    wire.side_effect = TimeoutError("sensitive broker message")
    h.rust.get_order_list.return_value = []

    async def exercise():
        await getattr(h.client, f"_{op}_order")(command_for(order, order=order))
        await asyncio.gather(*h.client._lookup_tasks.values())

    h.run(exercise())
    wire.assert_called_once()
    assert h.rust.get_order_list.call_count == 3
    (issue,) = issues
    assert issue.outcome == "UNKNOWN" and issue.operation == op
    assert issue.client_order_id == order.client_order_id and issue.venue_order_id == order.venue_order_id
    assert "sensitive" not in repr(issue) and not order.is_closed


def test_delayed_execution_engine_cannot_resend_the_same_submission_after_a_rejection(h):
    h.client.generate_order_submitted = MagicMock()
    h.client.generate_order_rejected = MagicMock()
    h.rust.place_order.side_effect = RuntimeError("denied")
    order = h.add_limit_order(submitted=False)
    cmd = command_for(order, order=order)
    for _ in range(2):
        h.run(h.client._submit_order(cmd))
    h.rust.place_order.assert_called_once()
    h.client.generate_order_rejected.assert_called_once()


@pytest.mark.parametrize("op", ["submit", "cancel"])
@pytest.mark.parametrize("push", [True, False])
def test_acknowledged_commands_check_for_missing_status_without_resending(h, monkeypatch, op, push):
    monkeypatch.setattr(execution, "_CONFIRMATION_DELAYS", (0.01, 0.01))
    h.client._acquired = True
    h.client._restored_generation = h.client._conn.generation
    order = h.add_limit_order(submitted=op != "submit")
    if op == "cancel":
        h.accept(order)
        h.pending_cancel(order)
    row = h.order_push(status=FUTU_ORDER_STATUS_CANCELLED_ALL) if op == "cancel" else h.order_push()
    h.rust.get_order_list.return_value = [row["order"]]
    wire = h.rust.place_order if op == "submit" else h.rust.modify_order
    notices = []
    h.msgbus.subscribe(topic=FutuOrderCommandIssue.TOPIC, handler=notices.append)

    async def exercise():
        command = command_for(order, order=order)
        await getattr(h.client, f"_{op}_order")(command)
        assert h.client._lookup_tasks
        await getattr(h.client, f"_{op}_order")(command)
        if push:
            h.client._handle_push_order(row)
        await asyncio.gather(*h.client._lookup_tasks.values())

    h.run(exercise())
    assert not notices and not h.client._lookup_tasks and not h.client._pending_cancels
    wire.assert_called_once()
    assert h.rust.get_order_list.call_count == int(not push)
    assert len(h.events_of(OrderAccepted if op == "submit" else OrderCanceled)) == 1


def test_single_and_bulk_cancel_overlap_send_one_request(h):
    order = h.add_limit_order()
    h.accept(order)
    h.pending_cancel(order)
    cmd = command_for(order)
    entered, release = Event(), Event()

    def hold(*args):
        entered.set()
        assert release.wait(4)

    async def exercise():
        h.rust.modify_order.side_effect = hold
        first = asyncio.create_task(h.client._cancel_order(cmd))
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            await h.client._cancel_all_orders(cmd)
            await h.client._batch_cancel_orders(command_for(order, cancels=[cmd]))
            await h.client._cancel_order(cmd)
        finally:
            release.set()
        await first

    h.run(exercise())
    h.rust.modify_order.assert_called_once()
    assert not h.client._pending_cancels and not h.events


@pytest.mark.parametrize("op", ["modify", "cancel"])
@pytest.mark.parametrize("reason", ["recovering", "wrong_generation", "disconnected"])
def test_no_order_changes_during_session_recovery(h, op, reason):
    order = h.add_limit_order()
    h.accept(order)
    h.client._recovering = reason == "recovering"
    h.client._acquired = True
    h.client._restored_generation = h.client._conn.generation + int(reason == "wrong_generation")
    h.rust.is_connected.return_value = reason != "disconnected"
    getattr(h, "pending_update" if op == "modify" else "pending_cancel")(order)
    h.run(getattr(h.client, f"_{op}_order")(command_for(order)))
    h.rust.modify_order.assert_not_called()
    assert len(h.events_of(OrderModifyRejected if op == "modify" else OrderCancelRejected)) == 1
    assert order.status == OrderStatus.ACCEPTED
