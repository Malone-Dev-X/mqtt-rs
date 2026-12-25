"""Slow peers and callback reentry must not hold the Python driver."""

from pathlib import Path
from queue import Queue
import socket
import subprocess
import sys
import threading

import pyrs_mqtt
import pytest

from async_support import run_call
from publish_support import connected
from control_peer import recv_packet


def callback_reentry(kind, callback_kind):
    with connected(kind) as (client, conn, _callbacks, _logs):
        finished = threading.Event()

        def command(*args):
            if callback_kind == 'log' and args[0] != 'ERROR':
                return
            if kind == 'sync':
                client.unsubscribe('callback/reentry')
            else:
                run_call(client.unsubscribe, 'callback/reentry')
            if callback_kind == 'log':
                # Disconnect also emits a log; detach before the client closes.
                client.set_on_log(None)
            finished.set()

        if callback_kind == 'message':
            client.set_on_message(command)
            conn.sendall(b'\x30\x09\x00\x05input\x00x')
        else:
            client.set_on_log(command)
            # Trigger a log without closing the socket: reject an outbound QoS 1 publication.
            if kind == 'sync':
                client.publish('rejected', b'x', 1)
            else:
                run_call(client.publish, 'rejected', b'x', 1)
            _header, body = recv_packet(conn)
            end = 2 + int.from_bytes(body[:2], 'big')
            conn.sendall(b'\x40\x04' + body[end : end + 2] + b'\x87\x00')
        header, body = recv_packet(conn)
        assert header == 0xA2
        conn.sendall(b'\xb0\x04' + body[:2] + b'\x00\x00')
        assert finished.wait(2), 'callback command stalled'


def connect_callback_reentry(kind):
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen()
        listener.settimeout(3)
        uri = f'mqtt://127.0.0.1:{listener.getsockname()[1]}'
        client = pyrs_mqtt.Client(uri) if kind == 'sync' else pyrs_mqtt.AsyncClient()
        finished = threading.Event()

        def callback():
            if kind == 'sync':
                client.unsubscribe('from/connect')
            else:
                run_call(client.unsubscribe, 'from/connect')
            finished.set()

        client.set_on_connect(callback)
        if kind == 'sync':
            client.connect()
        else:
            run_call(client.connect, uri, 'reentry')
        conn, _ = listener.accept()
        with conn:
            conn.settimeout(3)
            recv_packet(conn)
            conn.sendall(b'\x20\x02\x00\x00')
            header, body = recv_packet(conn)
            assert header == 0xA2
            conn.sendall(b'\xb0\x02' + body[:2])
            assert finished.wait(2)
        if kind == 'sync':
            client.disconnect()
        else:
            run_call(client.disconnect)


def loop_shutdown():
    with connected('sync') as (client, _conn, _callbacks, _logs):
        waiter = threading.Thread(target=client.loop_forever, daemon=True)
        waiter.start()
        client.disconnect()
        waiter.join(1)
        assert not waiter.is_alive(), 'disconnect did not wake loop_forever'


@pytest.mark.parametrize(
    'kind,case',
    [
        ('sync', 'message'),
        ('sync', 'connect'),
        ('async', 'connect'),
        ('sync', 'log'),
        ('async', 'log'),
        ('sync', 'loop'),
    ],
)
def test_callbacks_and_waiters_do_not_deadlock(kind, case):
    result = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), kind, case],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('budget', ['entries', 'bytes'])
def test_slow_python_consumer_disconnects_with_bounded_messages(kind, budget):
    release = threading.Event()
    started = threading.Event()
    try:
        with connected(kind) as (client, conn, _callbacks, _logs):
            if kind == 'sync':

                def slow_callback(_message):
                    started.set()
                    release.wait(5)

                client.set_on_message(slow_callback)
            # Cross 64 MiB before 256 entries, or exhaust entries with tiny messages.
            payload_size, count = (512 * 1024, 140) if budget == 'bytes' else (1, 300)
            body = b'\x00\x01t\x00' + b'x' * payload_size
            size = len(body)
            remaining = bytearray()
            while size:
                digit, size = size % 128, size // 128
                remaining.append(digit | (0x80 if size else 0))
            packet = b'\x30' + remaining + body
            conn.sendall(packet)
            if kind == 'sync':
                assert started.wait(2)

            def flood():
                try:
                    conn.sendall(packet * count)
                except (ConnectionError, OSError):
                    pass

            sender = threading.Thread(target=flood, daemon=True)
            sender.start()
            try:
                assert conn.recv(1) in (b'\xe0', b'')
            except ConnectionError:
                pass
            sender.join(2)
            assert not sender.is_alive()
    finally:
        release.set()


def test_async_event_waiter_wakes_when_disconnected():
    with connected('async') as (client, _conn, _callbacks, _logs):
        events = client.events()
        outcome = Queue()

        def consume():
            try:
                while run_call(events.next) is not None:
                    pass
                outcome.put(None)
            except Exception as error:
                outcome.put(error)

        waiter = threading.Thread(target=consume, daemon=True)
        waiter.start()
        run_call(client.disconnect)
        waiter.join(2)
        assert not waiter.is_alive()
        assert outcome.get_nowait() is None


@pytest.mark.parametrize('kind', ['sync', 'async'])
def test_disconnect_then_connect_restarts_the_same_client(kind):
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen()
        listener.settimeout(2)
        uri = f'mqtt://127.0.0.1:{listener.getsockname()[1]}'
        client = pyrs_mqtt.Client(uri) if kind == 'sync' else pyrs_mqtt.AsyncClient()
        ready = threading.Event()
        client.set_on_connect(ready.set)
        for _ in range(2):
            ready.clear()
            if kind == 'sync':
                client.connect()
            else:
                run_call(client.connect, uri, 'again')
            peer, _ = listener.accept()
            with peer:
                peer.settimeout(2)
                assert recv_packet(peer)[0] == 0x10
                peer.sendall(b'\x20\x02\x00\x00')
                assert ready.wait(2)
                if kind == 'sync':
                    client.disconnect()
                else:
                    run_call(client.disconnect)
                assert recv_packet(peer)[0] == 0xE0


@pytest.mark.parametrize('kind', ['sync', 'async'])
def test_disconnect_callback_can_replace_itself(kind):
    with connected(kind) as (client, _conn, _callbacks, _logs):
        finished = threading.Event()

        def callback():
            client.set_on_disconnect(None)
            finished.set()

        client.set_on_disconnect(callback)
        if kind == 'sync':
            client.disconnect()
        else:
            run_call(client.disconnect)
        assert finished.is_set(), 'disconnect retained a Python borrow during the callback'


@pytest.mark.parametrize('qos', [1, 2])
def test_publish_helper_waits_for_qos_completion(qos):
    outcome = Queue()
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen()
        listener.settimeout(3)
        uri = f'mqtt://127.0.0.1:{listener.getsockname()[1]}'

        def publish():
            try:
                pyrs_mqtt.publish.single('helper', b'value', qos=qos, broker=uri, connect_timeout=2)
                outcome.put(None)
            except Exception as error:
                outcome.put(error)

        worker = threading.Thread(target=publish, daemon=True)
        worker.start()
        conn, _ = listener.accept()
        with conn:
            conn.settimeout(3)
            assert recv_packet(conn)[0] == 0x10
            conn.sendall(b'\x20\x02\x00\x00')
            header, body = recv_packet(conn)
            assert header & 0xF0 == 0x30
            end = 2 + int.from_bytes(body[:2], 'big')
            packet_id = body[end : end + 2]
            worker.join(0.1)
            assert worker.is_alive(), 'helper returned before acknowledgment'
            conn.sendall(bytes([0x40 if qos == 1 else 0x50, 2]) + packet_id)
            if qos == 2:
                assert recv_packet(conn)[0] == 0x62
                conn.sendall(b'\x70\x02' + packet_id)
            worker.join(2)
            assert not worker.is_alive()
            assert outcome.get(timeout=1) is None


if __name__ == '__main__':
    kind, case = sys.argv[1:]
    if case == 'connect':
        connect_callback_reentry(kind)
    elif case == 'loop':
        loop_shutdown()
    else:
        callback_reentry(kind, case)
