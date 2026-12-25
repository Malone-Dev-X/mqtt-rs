"""Controlled MQTT peer for subscription acknowledgment regressions."""

from __future__ import annotations

import socket
import threading
from contextlib import contextmanager
from typing import Generator

import pyrs_mqtt
from async_support import resolve


async def receive_messages(events: pyrs_mqtt.Events, count: int, consumed: threading.Event | None = None) -> None:
    """Consume the bounded Python queue while acknowledgment calls are pending."""
    for _ in range(count):
        message = await resolve(events.next())
        assert message is not None, 'event stream closed before every delivery'
        assert message.topic == 'suback/test'
        assert message.payload == b'retained'
        if consumed is not None:
            consumed.set()


def recv_exact(conn: socket.socket, size: int) -> bytes:
    data = bytearray()
    while len(data) < size:
        chunk = conn.recv(size - len(data))
        if not chunk:
            raise EOFError('peer closed before the complete MQTT packet')
        data.extend(chunk)
    return bytes(data)


def recv_packet(conn: socket.socket) -> tuple[int, bytes]:
    header = recv_exact(conn, 1)[0]
    length = 0
    for shift in range(0, 28, 7):
        digit = recv_exact(conn, 1)[0]
        length |= (digit & 0x7F) << shift
        if not digit & 0x80:
            return header, recv_exact(conn, length)
    raise ValueError('invalid MQTT remaining length')


@contextmanager
def ack_peer(
    protocol: str,
    reason: int,
    retained_count: int = 0,
    *,
    unsubscribe: bool = False,
    consumed: threading.Event | None = None,
) -> Generator[tuple[str, threading.Event, threading.Event], None, None]:
    protocol_name, protocol_level = {
        '3': (b'MQIsdp', 3),
        '3.1': (b'MQIsdp', 3),
        '4': (b'MQTT', 4),
        '3.1.1': (b'MQTT', 4),
        '5': (b'MQTT', 5),
        '5.0': (b'MQTT', 5),
    }[protocol]
    received = threading.Event()
    release_ack = threading.Event()
    stop = threading.Event()
    errors: list[Exception] = []
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        listener.settimeout(3)
        host, port = listener.getsockname()

        def serve() -> None:
            try:
                conn, _ = listener.accept()
                with conn:
                    conn.settimeout(3)
                    header, body = recv_packet(conn)
                    assert header == 0x10
                    name_len = int.from_bytes(body[:2], 'big')
                    assert (body[2 : 2 + name_len], body[2 + name_len]) == (protocol_name, protocol_level)
                    conn.sendall(b'\x20\x03\x00\x00\x00' if protocol_level == 5 else b'\x20\x02\x00\x00')
                    header, body = recv_packet(conn)
                    assert header == (0xA2 if unsubscribe else 0x82)
                    received.set()
                    assert release_ack.wait(3), 'test did not release acknowledgment'
                    # Pacing keeps the 256-entry Python queue from overflowing while
                    # >256 retained deliveries exercise the engine event pump.
                    publish = b'\x00\x0bsuback/test' + (b'\x00' if protocol_level == 5 else b'') + b'retained'
                    packet = bytes([0x31, len(publish)]) + publish
                    for _ in range(retained_count):
                        conn.sendall(packet)
                        if consumed is not None:
                            assert consumed.wait(3), 'Python consumer did not drain retained message'
                            consumed.clear()
                    ack = body[:2] + (b'\x00' if protocol_level == 5 else b'')
                    if protocol_level == 5 or not unsubscribe:
                        ack += bytes([reason])
                    conn.sendall(bytes([0xB0 if unsubscribe else 0x90, len(ack)]) + ack)
                    stop.wait(3)
            except (OSError, EOFError, AssertionError, ValueError) as error:
                if not stop.is_set():
                    errors.append(error)

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        try:
            yield f'mqtt://{host}:{port}', received, release_ack
        finally:
            release_ack.set()
            stop.set()
            thread.join(timeout=4)
            assert not thread.is_alive(), 'controlled MQTT peer did not stop'
            if errors:
                raise errors[0]
