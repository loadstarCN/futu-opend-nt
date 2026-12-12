"""Tests for the shared connection manager."""

from __future__ import annotations

import asyncio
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
