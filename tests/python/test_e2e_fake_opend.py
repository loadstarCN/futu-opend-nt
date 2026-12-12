"""End-to-end tests of the Rust client against an in-process fake OpenD.

These cover the connection lifecycle the unit tests cannot: handshake,
request/response over TCP, push delivery, disconnect detection, reconnect
with push channels kept alive, and request timeouts.
"""

from __future__ import annotations

import asyncio
import time

import pytest

from tests.python.fake_opend import (
    FakeOpenD,
    basic_qot_push,
    f_bytes,
    f_double,
    f_str,
    f_varint,
    global_state_response,
    init_connect_response,
)

pytest.importorskip("futu_opend_nt._rust", reason="Rust extension not built (run `maturin develop`)")

from futu_opend_nt._rust import PyFutuClient  # noqa: E402


@pytest.fixture
def server():
    srv = FakeOpenD().start()
    yield srv
    srv.stop()


def _connect(client: PyFutuClient, server: FakeOpenD, timeout: int = 2) -> None:
    client.connect("127.0.0.1", server.port, "e2e", 100, request_timeout_secs=timeout)


def _wait(predicate, timeout: float = 3.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


class TestConnectionLifecycle:
    def test_unrepresentable_deadline_is_rejected_before_opening_a_socket(self, server):
        client = PyFutuClient()
        try:
            with pytest.raises(RuntimeError, match="platform clock range"):
                _connect(client, server, timeout=2**64 - 1)
            assert not client.is_connected() and not server.received
            _connect(client, server)
            assert client.connection_generation() == 1
        finally:
            client.disconnect()

    def test_queued_trade_writes_cannot_use_a_replacement_socket(self, server):
        client = PyFutuClient()
        try:
            _connect(client, server)
            first = client.connection_generation()
            client.disconnect()
            _connect(client, server)
            assert client.connection_generation() == first + 1
            for method, args in (
                (client.sub_acc_push, ([42],)),
                (client.unlock_trade, (True, "a" * 32)),
                (client.place_order, (0, 42, 1, 1, 1, "00700", 100, 300)),
                (client.place_combo_order, (0, 42, 2, [], 1, 1)),
                (client.modify_order, (0, 42, 1, 555, 1, 100, 300)),
                (client.modify_order, (0, 42, 1, 555, 2)),
            ):
                with pytest.raises(ValueError, match="generation changed"):
                    method(*args, expected_generation=first)
            assert all(p in (1001, 1004) for p, _ in server.received)
            client.sub_acc_push([42], expected_generation=first + 1)
            assert sum(p == 2008 for p, _ in server.received) == 1
        finally:
            client.disconnect()

    def test_handshake_timeout_allows_clean_retry(self, server):
        client = PyFutuClient()
        server.ignore_protos.add(1001)
        try:
            with pytest.raises(RuntimeError, match="timed out.*1001"):
                _connect(client, server, timeout=1)
            assert not client.is_connected()
            assert client.connection_generation() == 0
            server.ignore_protos.clear()
            _connect(client, server)
            assert client.is_connected()
            assert client.connection_generation() == 1
        finally:
            client.disconnect()

    def test_handshake_request_and_push(self, server):
        client = PyFutuClient()
        _connect(client, server)
        assert client.is_connected()
        assert not client.is_encrypted()
        assert client.connection_generation() == 1

        channel = client.start_push([3005])
        client.subscribe([(1, "00700")], [1], True)  # answered by the fake server
        assert any(p == 3001 for p, _ in server.received)

        server.push(3005, basic_qot_push(cur_price=345.6))
        msg = client.poll_push(channel, 2000)
        assert msg is not None
        assert msg["proto_id"] == 3005
        assert msg["data"][0]["code"] == "00700"
        assert msg["data"][0]["cur_price"] == 345.6

        assert client.poll_push(channel, 50) is None  # timeout -> None, no exception
        client.disconnect()
        assert not client.is_connected()

    def test_peer_close_is_detected_and_channel_survives_reconnect(self, server):
        client = PyFutuClient()
        _connect(client, server)
        channel = client.start_push([3005])

        server.drop_connections()
        with pytest.raises(ConnectionError):
            client.poll_push(channel, 2000)
        assert not client.is_connected()
        with pytest.raises(RuntimeError, match="(?i)disconnected|not connected|timed out"):
            client.subscribe([(1, "00700")], [1], True)

        # Reconnect: same channel id keeps receiving pushes
        _connect(client, server)
        assert client.is_connected()
        assert client.connection_generation() == 2
        assert _wait(lambda: server.connection_count == 1)
        server.push(3005, basic_qot_push(cur_price=1.5))
        msg = client.poll_push(channel, 2000)
        assert msg["data"][0]["cur_price"] == 1.5
        client.disconnect()

    def test_connect_is_idempotent_while_alive(self, server):
        client = PyFutuClient()
        _connect(client, server)
        _connect(client, server)
        assert client.connection_generation() == 1
        client.disconnect()

    def test_request_timeout_does_not_hang(self):
        srv = FakeOpenD(ignore_protos={3001}).start()
        try:
            client = PyFutuClient()
            _connect(client, srv, timeout=1)
            started = time.time()
            with pytest.raises(RuntimeError, match="timed out"):
                client.subscribe([(1, "00700")], [1], True)
            assert time.time() - started < 5
            assert client.is_connected()  # a slow reply is not a dead link
            client.disconnect()
        finally:
            srv.stop()

    def test_place_order_lost_response_is_a_transport_error(self, server):
        server.ignore_protos.add(2202)
        client = PyFutuClient()
        _connect(client, server, timeout=1)
        try:
            with pytest.raises(ConnectionError, match="timed out"):
                client.place_order(0, 12345, 1, 1, 1, "00700", 100.0, 300.0)
            assert sum(proto == 2202 for proto, _ in server.received) == 1
        finally:
            client.disconnect()

    def test_poll_push_async(self, server):
        client = PyFutuClient()
        _connect(client, server)
        channel = client.start_push([3005])

        async def run():
            waiter = asyncio.ensure_future(client.poll_push_async(channel))
            await asyncio.sleep(0.1)
            await asyncio.to_thread(server.push, 3005, basic_qot_push(cur_price=9.9))
            msg = await asyncio.wait_for(waiter, 3)
            assert msg["data"][0]["cur_price"] == 9.9

            waiter = asyncio.ensure_future(client.poll_push_async(channel))
            await asyncio.sleep(0.1)
            await asyncio.to_thread(server.drop_connections)
            with pytest.raises(ConnectionError):
                await asyncio.wait_for(waiter, 3)

        asyncio.run(run())
        client.disconnect()


@pytest.fixture
def connected(server):
    client = PyFutuClient()
    _connect(client, server)
    try:
        yield client
    finally:
        client.disconnect()


@pytest.mark.parametrize("proto", [1003, 3005, 3007, 3011, 3013, 2208, 2218])
def test_push_requires_explicit_success_even_with_a_payload(connected, server, proto):
    stream = connected.start_push([proto, 3005])
    payload = f_bytes(4, b"")
    server.push_batch([
        (proto, f_varint(1, -1) + f_str(2, "private details") + payload),
        (proto, payload),  # absent retType has a non-success protobuf default
        (3005, basic_qot_push(cur_price=11.25)),
    ])
    for code in (-1, -400):
        with pytest.raises(ValueError, match=f"retType={code}") as error:
            connected.poll_push(stream, 2000)
        assert "private" not in str(error.value)
    assert connected.poll_push(stream, 2000)["data"][0]["cur_price"] == 11.25


def test_explicit_order_session_fails_closed_on_legacy_opend(connected, server):
    with pytest.raises(ValueError, match="9.4.5408"):
        connected.place_order(1, 42, 2, 1, 1, "AAPL", 1.0, 123.0, session=4)
    assert not any(proto in (1002, 2202) for proto, _ in server.received)


def test_session_build_is_bound_to_one_connection_and_cannot_be_forged_by_a_mismatched_response(server):
    server.handlers[1001] = lambda _: init_connect_response(version=904)
    header = f_varint(1, 0) + f_varint(2, 42) + f_varint(3, 2)
    server.handlers[2202] = lambda _: f_varint(1, 0) + f_bytes(4, f_bytes(1, header) + f_varint(2, 801))
    client = PyFutuClient()
    args = (0, 42, 2, 1, 1, "AAPL", 1.0, 123.0)
    _connect(client, server)
    try:
        first = client.connection_generation()
        client.place_order(*args)
        assert not any(p == 1002 for p, _ in server.received)
        server.handlers[1002] = lambda _: global_state_response(version=1005, build=6508)
        with pytest.raises(ValueError, match="9.4.5408"):
            client.place_order(*args, session=1)
        server.handlers[1002] = lambda _: global_state_response(version=904, build=5408)
        assert client.get_server_build_no(expected_generation=first) == 5408
        assert client.place_order(*args, session=1)["order_id"] == 801
        assert sum(p == 1002 for p, _ in server.received) == 2
        client.disconnect()
        _connect(client, server)
        server.handlers[1002] = lambda _: global_state_response(version=904, build=5407)
        with pytest.raises(ValueError, match="generation"):
            client.get_server_build_no(expected_generation=first)
        with pytest.raises(ValueError, match="9.4.5408"):
            client.place_order(*args, session=1)
        assert sum(p == 1002 for p, _ in server.received) == 3
        assert sum(p == 2202 for p, _ in server.received) == 2
    finally:
        client.disconnect()


def test_order_session_wire_and_reconciliation(server):
    server.handlers[1001] = lambda _: init_connect_response(version=1005)
    header = f_varint(1, 1) + f_varint(2, 42) + f_varint(3, 2)

    def response(payload):
        return f_varint(1, 0) + f_bytes(4, f_bytes(1, header) + payload)

    sent = []
    server.handlers[2202] = lambda body: sent.append(body) or response(f_varint(2, 801))
    client = PyFutuClient()
    _connect(client, server)
    try:
        args = (1, 42, 2, 1, 1, "AAPL", 1.0, 123.0)
        generation = client.connection_generation()
        for options in (
            {"session": 0}, {"session": 5}, {"session": 1, "fill_outside_rth": False},
            {"session": 3, "sec_market": 1}, {"session": 4, "time_in_force": 1},
        ):
            with pytest.raises(ValueError):
                client.place_order(*args, **options)
        with pytest.raises(ValueError, match="extended hours"):
            client.place_order(0, *args[1:], session=2)
        with pytest.raises(ValueError, match="generation"):
            client.place_order(*args, session=3, expected_generation=generation + 1)
        assert not any(proto == 2202 for proto, _ in server.received)
        client.place_order(*args, fill_outside_rth=False)
        for session in (1, 2, 3, 4):
            ack = client.place_order(*args, session=session, expected_generation=generation)
            assert ack["order_id"] == 801
        original, *explicit = sent
        assert original.endswith(f_double(7, 123.0) + f_varint(13, 0))
        assert len(explicit) == 4
        for session, data in enumerate(explicit, start=1):
            assert data.endswith(f_double(7, 123.0) + f_varint(18, session))

        channel = client.start_push([2208])
        for returned in (None, 3, 99):
            row = (
                f_varint(1, 1) + f_varint(2, 1) + f_varint(3, 5) + f_varint(4, 801)
                + f_str(5, "EX801") + f_str(6, "AAPL") + f_str(7, "Apple")
                + f_double(8, 1.0) + f_double(9, 123.0) + f_str(10, "2026-09-01 10:00:00")
                + f_str(11, "2026-09-01 10:00:01") + f_varint(15, 2)
                + (f_varint(27, returned) if returned is not None else b"")
            )
            message = response(f_bytes(2, row))
            server.handlers[2201] = server.handlers[2221] = lambda _, data=message: data
            server.push(2208, message)
            push = client.poll_push(channel, 2000)["data"]["order"]
            assert push["session"] == returned
            assert client.get_order_list(1, 42, 2) == [push]
            assert client.get_history_order_list(1, 42, 2) == [push]
    finally:
        client.disconnect()


def _trade_event(proto_id: int, order_id: int) -> tuple[int, bytes]:
    header = f_varint(1, 1) + f_varint(2, 12345) + f_varint(3, 1)
    time_text = "2026-09-01 10:00:00"
    row = (
        f_varint(1, 1)
        + f_varint(2, 1 if proto_id == 2208 else order_id + 10000)
        + (f_varint(3, 5) if proto_id == 2208 else f_str(3, f"F{order_id}"))
        + f_varint(4, order_id)
        + f_str(5, f"O{order_id}")
        + f_str(6, "00700")
        + f_str(7, "TENCENT")
        + f_double(8, 100)
        + f_double(9, 290)
        + f_str(10, time_text)
        + (f_str(11, time_text) if proto_id == 2208 else b"")
    )
    return proto_id, f_varint(1, 0) + f_bytes(4, f_bytes(1, header) + f_bytes(2, row))


def test_interleaved_trade_frames_remain_in_wire_order(connected, server):
    stream = connected.start_push([2208, 2218, 2208])
    expected = [(proto, number) for number in range(1, 129) for proto in (2208, 2218)]
    server.push_batch(_trade_event(*event) for event in expected)
    for proto, order_id in expected:
        msg = connected.poll_push(stream, 2000)
        assert msg["proto_id"] == proto
        assert msg["data"]["order" if proto == 2208 else "fill"]["order_id"] == order_id
    assert connected.poll_push(stream, 20) is None


def test_consumers_join_and_leave_without_disrupting_peers(connected, server):
    with pytest.raises(ValueError, match="protocol"):
        connected.start_push([])
    original = connected.start_push([3005])
    server.push(3005, basic_qot_push(cur_price=11))
    connected.subscribe([(1, "00700")], [1], True)  # barrier after the first push
    other = connected.start_push([3005])
    server.push(3005, basic_qot_push(cur_price=22))
    for channel, price in ((original, 11), (other, 22), (original, 22)):
        assert connected.poll_push(channel, 2000)["data"][0]["cur_price"] == price
    assert connected.stop_push(original)
    assert not connected.stop_push(original)
    with pytest.raises(RuntimeError, match="Unknown push channel"):
        connected.poll_push(original)
    server.push(3005, basic_qot_push(cur_price=33))
    assert connected.poll_push(other, 2000)["data"][0]["cur_price"] == 33
    assert connected.start_push([3005]) > other


def test_stopping_one_consumer_wakes_all_its_waiters(connected):
    async def run():
        channel = connected.start_push([3005])
        polls = [connected.poll_push_async(channel) for _ in range(3)]
        assert connected.stop_push(channel)
        results = await asyncio.wait_for(asyncio.gather(*polls, return_exceptions=True), 2)
        assert all(isinstance(result, ConnectionError) for result in results)
        assert connected.is_connected()

    asyncio.run(run())


@pytest.mark.parametrize("overflow", [False, True])
def test_reconnect_discards_old_backlog_and_preserves_channel_ids(connected, server, overflow):
    active = connected.start_push([3005])
    removed = connected.start_push([3005])
    assert connected.stop_push(removed)
    if overflow:
        server.push_batch([(3005, basic_qot_push(cur_price=11))] * 4097)
        assert _wait(lambda: not connected.is_connected())
    else:
        server.push(3005, basic_qot_push(cur_price=11))
        connected.subscribe([(1, "00700")], [1], True)
        connected.disconnect()
    with pytest.raises(ConnectionError):
        connected.poll_push(active, 1000)
    _connect(connected, server)
    assert connected.connection_generation() == 2
    assert _wait(lambda: server.connection_count == 1)
    server.push(3005, basic_qot_push(cur_price=22))
    assert connected.poll_push(active, 2000)["data"][0]["cur_price"] == 22
    with pytest.raises(RuntimeError, match="Unknown push channel"):
        connected.poll_push(removed)


def test_explicit_disconnect_interrupts_inflight_request_and_allows_reconnect(connected, server):
    async def run():
        server.ignore_protos.add(3001)
        request = asyncio.create_task(asyncio.to_thread(connected.subscribe, [(1, "00700")], [1], True))
        assert await asyncio.to_thread(_wait, lambda: any(p == 3001 for p, _ in server.received))
        connected.disconnect()
        with pytest.raises(RuntimeError, match="(?i)disconnected"):
            await asyncio.wait_for(request, 1)
        assert await asyncio.to_thread(_wait, lambda: server.connection_count == 0)
        server.ignore_protos.clear()
        _connect(connected, server)
        connected.subscribe([(1, "00700")], [1], True)
        assert sum(p == 3001 for p, _ in server.received) == 2

    asyncio.run(run())
