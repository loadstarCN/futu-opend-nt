"""Tests for the shared connection manager."""

from __future__ import annotations

import asyncio
from threading import Event
from unittest.mock import MagicMock

import pytest

from futu_opend_nt.config import FutuDataClientConfig, FutuExecClientConfig
from futu_opend_nt.connection import FutuConnectionManager
from futu_opend_nt.factories import _get_shared_manager


def _client(connected: bool = False) -> MagicMock:
    client = MagicMock()
    client.is_connected.return_value = connected
    client.connection_generation.return_value = 0

    def connect(*args, **kwargs):
        client.is_connected.return_value = True
        client.connection_generation.return_value += 1

    def disconnect():
        client.is_connected.return_value = False

    client.connect.side_effect = connect
    client.disconnect.side_effect = disconnect
    return client


def test_acquire_connects_once_and_release_disconnects_last():
    client = _client()
    mgr = FutuConnectionManager(client, "127.0.0.1", 11111, "id", 100, rsa_key_path=None, request_timeout=3.0)

    async def run():
        assert await mgr.acquire() is True  # data client
        assert await mgr.acquire() is False  # exec client reuses
        assert mgr.refcount == 2
        assert client.connect.call_count == 1
        kwargs = client.connect.call_args.kwargs
        assert kwargs["request_timeout_secs"] == 3
        assert "rsa_key_path" not in kwargs

        await mgr.release()
        assert client.disconnect.call_count == 0  # other consumer still active
        await mgr.release()
        assert client.disconnect.call_count == 1
        assert mgr.refcount == 0

    asyncio.run(run())


def test_failed_acquire_does_not_count_a_consumer():
    client = _client()
    client.connect.side_effect = RuntimeError("OpenD down")
    mgr = FutuConnectionManager(client, "h", 1)

    async def run():
        for _ in range(2):
            try:
                await mgr.acquire()
            except RuntimeError:
                pass
        assert mgr.refcount == 0
        # once OpenD is back a real acquire counts normally
        client.connect.side_effect = lambda *a, **k: client.is_connected.__setattr__("return_value", True)
        assert await mgr.acquire() is True
        assert mgr.refcount == 1

    asyncio.run(run())


def test_ensure_connected_reconnects_only_when_down():
    client = _client(connected=True)
    mgr = FutuConnectionManager(client, "h", 1)

    async def run():
        assert await mgr.ensure_connected() is False
        client.is_connected.return_value = False
        assert await mgr.ensure_connected() is True
        assert mgr.generation == 1
        assert mgr.is_connected

    asyncio.run(run())


def test_rsa_key_path_forwarded():
    client = _client()
    client.is_encrypted.return_value = True
    mgr = FutuConnectionManager(client, "h", 1, rsa_key_path="/tmp/key.pem")
    asyncio.run(mgr.ensure_connected())
    assert client.connect.call_args.kwargs["rsa_key_path"] == "/tmp/key.pem"


def test_connect_falls_back_when_client_lacks_kwargs():
    client = _client()
    calls = []

    def connect(*args, **kwargs):
        calls.append(kwargs)
        if kwargs:
            raise TypeError("unexpected keyword")
        client.is_connected.return_value = True

    client.connect.side_effect = connect
    mgr = FutuConnectionManager(client, "h", 1)
    asyncio.run(mgr.ensure_connected())
    assert calls[-1] == {}
    assert mgr.is_connected


def test_requested_encryption_never_retries_without_key():
    client = _client()
    client.connect.side_effect = TypeError("unexpected keyword argument 'rsa_key_path'")
    manager = FutuConnectionManager(client, "h", 1, rsa_key_path="test.pem")
    with pytest.raises(TypeError):
        asyncio.run(manager.acquire())
    assert manager.refcount == 0
    assert client.connect.call_count == 1


@pytest.mark.parametrize("connected", [True, False])
def test_plaintext_client_cannot_satisfy_an_encrypted_connection(connected):
    client = _client(connected)
    client.is_encrypted.return_value = False
    manager = FutuConnectionManager(client, "h", 1, rsa_key_path="test.pem")
    with pytest.raises(ConnectionError, match="encryption"):
        asyncio.run(manager.acquire())
    assert manager.refcount == 0
    assert client.connect.call_count == int(not connected)
    assert client.disconnect.call_count == int(not connected)


def test_connection_sharing_respects_key_timeout_and_event_loop(tmp_path):
    pytest.importorskip("futu_opend_nt._rust")
    first, second = asyncio.new_event_loop(), asyncio.new_event_loop()
    try:
        key = str(tmp_path / "key.pem")
        config = FutuDataClientConfig(rsa_key_path=key)
        manager = _get_shared_manager(config, first)
        assert manager is _get_shared_manager(FutuExecClientConfig(rsa_key_path=key), first)
        for other in (
            FutuExecClientConfig(),
            FutuDataClientConfig(rsa_key_path=str(tmp_path / "other.pem")),
            FutuDataClientConfig(rsa_key_path=key, request_timeout=2.0),
            FutuDataClientConfig(rsa_key_path=key, client_id="different"),
        ):
            assert manager.client is not _get_shared_manager(other, first).client
        assert manager.client is not _get_shared_manager(config, second).client
    finally:
        first.close()
        second.close()


async def _cancel_while_blocking(method, operation, *, after=None):
    entered, resume = Event(), Event()
    original = method.side_effect

    def blocked(*args, **kwargs):
        entered.set()
        assert resume.wait(5)
        return original(*args, **kwargs) if original else method.return_value

    method.side_effect = blocked
    task = asyncio.create_task(operation())
    try:
        assert await asyncio.to_thread(entered.wait, 3)
        for _ in range(2):
            task.cancel()
            await asyncio.sleep(0)
        if after is not None:
            after()
    finally:
        resume.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 3)
    method.side_effect = original


@pytest.mark.parametrize("shared", [False, True])
def test_cancelled_connect_closes_only_unclaimed_socket(shared):
    client = _client()
    manager = FutuConnectionManager(client, "h", 1)

    async def run():
        if shared:
            await manager.acquire()
            client.is_connected.return_value = False
        await _cancel_while_blocking(client.connect, manager.acquire)
        assert manager.refcount == int(shared)
        assert manager.is_connected == shared
        assert client.disconnect.call_count == int(not shared)
        assert await manager.acquire() is not shared
        await manager.release()
        if shared:
            assert manager.is_connected
            await manager.release()
        assert not manager.is_connected

    asyncio.run(run())


def test_cancelled_push_registration_removes_late_channel():
    client = _client()
    manager = FutuConnectionManager(client, "h", 1)
    client.start_push.return_value = 0

    async def run():
        await manager.acquire()
        await _cancel_while_blocking(client.start_push, lambda: manager.start_push([3005]))
        client.stop_push.assert_called_once_with(0)
        assert manager.refcount == 1
        assert manager.is_connected
        await manager.release()

    asyncio.run(run())


def test_cancelled_release_finishes_before_next_acquire():
    client = _client()
    manager = FutuConnectionManager(client, "h", 1)

    async def run():
        await manager.acquire()
        contenders = []
        await _cancel_while_blocking(
            client.disconnect,
            manager.release,
            after=lambda: contenders.append(asyncio.create_task(manager.acquire())),
        )
        assert await contenders[0] is True
        assert manager.refcount == 1
        assert manager.generation == 2
        assert manager.is_connected
        await manager.release()

    asyncio.run(run())


def test_socket_closed_during_handshake_does_not_count_as_acquired():
    client = _client()
    client.connect.side_effect = None
    manager = FutuConnectionManager(client, "h", 1)
    with pytest.raises(ConnectionError, match="initialization"):
        asyncio.run(manager.acquire())
    assert manager.refcount == 0
    client.disconnect.assert_called_once()
