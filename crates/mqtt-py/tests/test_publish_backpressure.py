"""Publication completions must not block either Python command bridge."""

from __future__ import annotations

import socket
import subprocess
import sys
import threading
from pathlib import Path

import pyrs_mqtt
import pytest

from async_support import run_call
from control_peer import recv_packet


def exercise_backpressure(kind: str, rejected: bool) -> None:
    queued = threading.Event()
    callback_entered = threading.Event()
    release_callback = threading.Event()
    buffer_full = threading.Event()
    completed = threading.Event()
    acknowledgments_drained = threading.Event()
    stop = threading.Event()
    errors = []
    rejection_count = 0
    # Rejection logs now have a bounded 256-entry queue; stay within that contract.
    count = 200 if rejected else 1002

    def on_log(level, _message):
        nonlocal rejection_count
        if level != 'ERROR':
            return
        rejection_count += 1
        if rejection_count == 1:
            callback_entered.set()
            assert release_callback.wait(5), 'slow callback was not released'
        if rejection_count == (count if rejected else 3):
            acknowledgments_drained.set()

    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        listener.settimeout(5)
        host, port = listener.getsockname()
        uri = f'mqtt://{host}:{port}'

        def serve():
            try:
                conn, _ = listener.accept()
                with conn:
                    conn.settimeout(5)
                    header, _ = recv_packet(conn)
                    assert header == 0x10
                    conn.sendall(b'\x20\x03\x00\x00\x00')
                    assert queued.wait(5), 'publications were not queued'
                    for index in range(count):
                        header, body = recv_packet(conn)
                        assert header == 0x32
                        topic_length = int.from_bytes(body[:2], 'big')
                        assert body[2 : 2 + topic_length] == f'backpressure/{index}'.encode()
                        packet_id = body[2 + topic_length : 4 + topic_length]
                        assert body[4 + topic_length :] == b'\x00' + f'message-{index}'.encode()
                        reason = 0x87 if rejected or index in (0, count - 2, count - 1) else 0
                        conn.sendall(b'\x40\x04' + packet_id + bytes([reason, 0]))
                        # Accepted completions still exceed the engine event buffer; logs stay bounded.
                        if index == (128 if rejected else 320):
                            buffer_full.set()
                    stop.wait(5)
            except Exception as error:
                errors.append(error)

        peer = threading.Thread(target=serve, daemon=True)
        peer.start()
        client = pyrs_mqtt.Client(uri) if kind == 'sync' else pyrs_mqtt.AsyncClient()
        client.set_protocol_version('5.0')
        client.set_on_log(on_log)
        if kind == 'sync':
            client.connect()
        else:
            run_call(client.connect, uri, 'backpressure-async')
        try:
            for index in range(count - 2):
                assert run_call(client.publish, f'backpressure/{index}', f'message-{index}'.encode(), 1) == 0
            queued.set()
            assert callback_entered.wait(5), 'rejection callback did not run'
            assert buffer_full.wait(5), 'broker did not fill the completion buffer'

            def publish():
                try:
                    for index in (count - 2, count - 1):
                        assert run_call(client.publish, f'backpressure/{index}', f'message-{index}'.encode(), 1) == 0
                    completed.set()
                except Exception as error:
                    errors.append(error)

            publisher = threading.Thread(target=publish, daemon=True)
            publisher.start()
            # Let the pending command reach the engine before releasing the callback.
            completed.wait(0.1)
            release_callback.set()
            assert completed.wait(5), 'publish deadlocked after the callback returned'
            assert acknowledgments_drained.wait(5), 'rejection events were lost'
            publisher.join(timeout=1)
            assert not publisher.is_alive(), 'publisher did not stop'
        finally:
            release_callback.set()
            stop.set()
            peer.join(timeout=6)
        if kind == 'sync':
            client.disconnect()
        else:
            run_call(client.disconnect)
        assert not peer.is_alive(), 'controlled MQTT peer did not stop'
        assert not errors, errors


@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('rejected', [False, True], ids=['accepted', 'rejected'])
def test_publish_drains_completion_events_while_awaiting_commands(kind, rejected):
    # Isolate a deadlock so pytest always regains control and reaps the process.
    result = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), kind, str(int(rejected))],
        capture_output=True,
        text=True,
        timeout=20,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


if __name__ == '__main__':
    exercise_backpressure(sys.argv[1], bool(int(sys.argv[2])))
