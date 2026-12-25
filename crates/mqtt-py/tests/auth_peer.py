"""Scripted MQTT 5 peer for initial authentication and reauthentication."""

from __future__ import annotations

import socket
import threading
from contextlib import contextmanager
from typing import Generator

from control_peer import recv_packet

METHOD = 'test-auth'
INITIAL = b'\x00initial\xff'
CHALLENGES = (b'\xffone\x00', b'\x00two\xfe')
FINAL = b'\x00final\xff'


def properties(data: bytes) -> bytes:
    method = METHOD.encode()
    return b'\x15' + len(method).to_bytes(2, 'big') + method + b'\x16' + len(data).to_bytes(2, 'big') + data


def auth(reason: int, data: bytes) -> bytes:
    props = properties(data)
    return bytes([reason, len(props)]) + props


def exchange(conn: socket.socket, *, initial: bool, bad_response: bool = False) -> None:
    for challenge in CHALLENGES:
        packet = auth(0x18, challenge)
        conn.sendall(bytes([0xF0, len(packet)]) + packet)
        if bad_response:
            return
        assert recv_packet(conn) == (0xF0, auth(0x18, challenge[::-1]))
    success = auth(0, FINAL)
    if initial:
        success = b'\x00' + success
    conn.sendall(bytes([0x20 if initial else 0xF0, len(success)]) + success)


@contextmanager
def auth_peer(mode: str = 'success') -> Generator[tuple[str, threading.Event], None, None]:
    received = threading.Event()
    stop = threading.Event()
    failures: list[Exception] = []
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        listener.settimeout(5)

        def serve() -> None:
            try:
                conn, _ = listener.accept()
                with conn:
                    conn.settimeout(5)
                    header, body = recv_packet(conn)
                    assert header == 0x10 and body[6] == 5 and properties(INITIAL) in body
                    exchange(conn, initial=True, bad_response=mode == 'initial-error')
                    if mode == 'initial-error':
                        assert conn.recv(1) == b''
                        received.set()
                    else:
                        assert recv_packet(conn) == (0xF0, auth(0x19, INITIAL))
                        received.set()
                        if mode == 'reject':
                            conn.sendall(b'\xe0\x02\x87\x00')
                        elif mode != 'timeout':
                            if mode == 'concurrent':
                                header, body = recv_packet(conn)
                                assert header == 0x30 and body.endswith(b'during-auth')
                            exchange(conn, initial=False, bad_response=mode == 'response-error')
                    stop.wait(15)
            except (OSError, EOFError, AssertionError, ValueError) as exc:
                failures.append(exc)

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        try:
            yield f'mqtt://127.0.0.1:{listener.getsockname()[1]}', received
        finally:
            stop.set()
            thread.join(6)
        assert not thread.is_alive()
        if failures:
            raise failures[0]
