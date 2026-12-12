"""OpenD wire interoperability using an independent, loopback-only implementation."""

import hashlib
import socket
import struct
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

import pytest
from Crypto.Cipher import AES, PKCS1_v1_5
from Crypto.PublicKey import RSA
from Crypto.Random import get_random_bytes
from Crypto.Util.Padding import pad, unpad

from tests.python.fake_opend import HEADER_FMT, HEADER_SIZE, f_bytes, f_str, f_varint
from tests.python.test_doctor import _state

rust = pytest.importorskip("futu_opend_nt._rust")


def read_bytes(conn, size):
    data = bytearray()
    while len(data) < size:
        part = conn.recv(size - len(data))
        if not part:
            raise EOFError("Unexpected disconnect during local frame test")
        data.extend(part)
    return bytes(data)


def receive(conn, decrypt):
    head = struct.unpack(HEADER_FMT, read_bytes(conn, HEADER_SIZE))
    magic, proto, _, _, serial, length, digest, _ = head
    assert magic == b"FT"
    plain = decrypt(read_bytes(conn, length))
    assert hashlib.sha1(plain).digest() == digest
    return proto, serial, plain


def send(conn, proto, serial, plain, wire, *, invalid_checksum=False):
    digest = hashlib.sha1(wire if invalid_checksum else plain).digest()
    header = struct.pack(HEADER_FMT, b"FT", proto, 0, 0, serial, len(wire), digest, bytes(8))
    conn.sendall(header + wire)


def serve(listener, rsa, mode):
    conn, _ = listener.accept()
    with conn:
        conn.settimeout(5)
        decryptor = PKCS1_v1_5.new(rsa)
        size = rsa.size_in_bytes()

        def decrypt_handshake(wire):
            return b"".join(decryptor.decrypt(wire[i : i + size], b"") for i in range(0, len(wire), size))

        proto, serial, payload = receive(conn, decrypt_handshake)
        assert proto == 1001 and f_varint(4, 2) in payload  # Common.PacketEncAlgo_AES_CBC
        key = get_random_bytes(8).hex()
        iv = get_random_bytes(8).hex()
        s2c = (
            f_varint(1, 1090)
            + f_varint(2, 42)
            + f_varint(3, 7)
            + f_str(4, key if mode != "bad_key" else "short")
            + f_varint(5, 60)
        )
        if mode != "missing_iv":
            s2c += f_str(6, iv)
        success = f_varint(1, 0) + f_bytes(4, s2c)
        peer = RSA.generate(1024) if mode == "other_key" else rsa
        wire = success if mode == "plain_handshake" else PKCS1_v1_5.new(peer.public_key()).encrypt(success)
        send(conn, proto, serial + int(mode == "bad_serial"), success, wire)
        if mode in ("bad_key", "missing_iv", "other_key", "plain_handshake", "bad_serial"):
            assert conn.recv(1) == b""
            return

        def cipher():
            return AES.new(key.encode(), AES.MODE_CBC, iv=iv.encode())

        for _ in range(2 if mode == "normal" else 1):
            proto, serial, payload = receive(conn, lambda data: unpad(cipher().decrypt(data), 16))
            assert proto == 1002 and payload == f_bytes(1, f_varint(1, 42))
            state = _state()
            wire = state if mode == "plain_packet" else cipher().encrypt(pad(state, 16))
            send(conn, proto, serial, state, wire, invalid_checksum=mode == "bad_checksum")
        assert conn.recv(1) == b""


@contextmanager
def gateway(mode):
    # No user key material. A different ephemeral RSA pair is generated per case.
    key = RSA.generate(1024)
    with tempfile.TemporaryDirectory() as temp, socket.socket() as listener, ThreadPoolExecutor(max_workers=1) as pool:
        path = Path(temp) / "test.pem"
        path.write_bytes(key.export_key())
        listener.bind(("127.0.0.1", 0))
        listener.settimeout(5)
        listener.listen()
        server = pool.submit(serve, listener, key, mode)
        client = rust.PyFutuClient()
        try:
            yield client, (*listener.getsockname(), "local-test", 100, str(path), 3)
        finally:
            client.disconnect()
            server.result(timeout=6)


def test_encrypted_gateway_uses_plaintext_checksum_and_per_packet_cbc():
    with gateway("normal") as (client, args):
        client.connect(*args)
        assert client.is_encrypted() and client.is_connected()
        for _ in range(2):
            assert client.get_global_state()["server_ver"] == 1090
        with pytest.raises(RuntimeError, match="different endpoint or key"):
            client.connect(*args[:4])


@pytest.mark.parametrize("mode", ["bad_key", "missing_iv", "plain_handshake", "other_key", "bad_serial"])
def test_encryption_negotiation_fails_before_any_application_request(mode):
    with gateway(mode) as (client, args):
        with pytest.raises(RuntimeError):
            client.connect(*args)
        assert not client.is_connected()
        assert not client.is_encrypted()
        assert client.connection_generation() == 0


@pytest.mark.parametrize("mode", ["plain_packet", "bad_checksum"])
def test_malformed_encrypted_response_closes_connection(mode):
    with gateway(mode) as (client, args):
        client.connect(*args)
        with pytest.raises((RuntimeError, ConnectionError)):
            client.get_global_state()
        assert not client.is_connected()
