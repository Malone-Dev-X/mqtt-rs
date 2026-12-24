"""Publish behavior while a broker is stopped and restarted.

QoS 1/2 publications enter the offline queue and complete after reconnecting.
Clean-session reconnects do not restore subscriptions automatically;
applications must subscribe again.
"""

from __future__ import annotations

import socket
import subprocess
import threading
import time
from types import SimpleNamespace
from typing import Iterator

import pytest
import pyrs_mqtt

from conftest import BROKER_BIN


def _free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(('127.0.0.1', 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _spawn_broker(port: int) -> subprocess.Popen:
    proc = subprocess.Popen(
        [BROKER_BIN, 'broker', '--listen', f'mqtt://127.0.0.1:{port}', '-q'],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    for _ in range(50):
        time.sleep(0.1)
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(0.5)
            s.connect(('127.0.0.1', port))
            s.close()
            return proc
        except OSError:
            continue
    proc.terminate()
    proc.wait()
    raise RuntimeError(f'broker did not become ready within 5 seconds (port {port})')


@pytest.fixture()
def flaky_broker() -> Iterator[SimpleNamespace]:
    """Start a function-scoped broker on an independent port for restart tests."""
    port = _free_port()
    proc = _spawn_broker(port)
    yield SimpleNamespace(port=port, proc=proc)
    if proc.poll() is None:
        proc.terminate()
        proc.wait()


def test_publish_while_down_completes_after_reconnect(flaky_broker: SimpleNamespace) -> None:
    """Accept an offline publish with status 1 and complete it after reconnection."""
    uri = f'mqtt://127.0.0.1:{flaky_broker.port}'
    topic = 'pytest/down-window'

    got: list[pyrs_mqtt.Message] = []
    disconnected = threading.Event()
    completed = threading.Event()
    c = pyrs_mqtt.Client(uri, client_id='down-win')
    c.set_on_message(lambda m: got.append(m))
    c.set_on_disconnect(disconnected.set)
    c.set_on_publish(lambda m: completed.set() if m.payload == b'pending' else None)
    c.connect()
    c.subscribe(topic, {'qos': 1})
    assert c.publish(topic, b'online-1', qos=1) == 0
    time.sleep(0.5)
    assert any(m.payload == b'online-1' for m in got), 'precondition: online publish failed'

    # Bound the call so a regression to waiting for reconnect cannot hang pytest.
    flaky_broker.proc.terminate()
    flaky_broker.proc.wait()
    assert disconnected.wait(3), 'client did not observe the stopped broker'

    res: dict[str, int] = {}

    def publish_while_down() -> None:
        res['status'] = c.publish(topic, b'pending', qos=1)

    t = threading.Thread(target=publish_while_down, daemon=True)
    t.start()
    t.join(timeout=2)
    assert not t.is_alive(), 'offline publish waited for reconnect instead of queueing'
    assert res.get('status') == 1, f'expected QueuedOffline(1), got {res.get("status")}'
    assert not completed.is_set(), 'offline acceptance must not trigger completion'

    # A successful PUBACK from the restarted broker completes the queued message.
    proc = _spawn_broker(flaky_broker.port)
    try:
        assert completed.wait(20), 'queued publication did not complete after reconnect'
    finally:
        c.disconnect()
        proc.terminate()
        proc.wait()


def test_resubscribe_after_reconnect_delivers(flaky_broker: SimpleNamespace) -> None:
    """Clean-session reconnection requires resubscription before new deliveries."""
    uri = f'mqtt://127.0.0.1:{flaky_broker.port}'
    topic = 'pytest/resub'

    got: list[pyrs_mqtt.Message] = []
    c = pyrs_mqtt.Client(uri, client_id='resub')
    c.set_on_message(lambda m: got.append(m))
    c.connect()
    c.subscribe(topic, {'qos': 0})
    flaky_broker.proc.terminate()
    flaky_broker.proc.wait()
    time.sleep(0.5)

    proc = _spawn_broker(flaky_broker.port)
    try:
        # Reconnect and subscribe again; subscription recovery belongs to the application.
        deadline = time.time() + 20.0
        ok = False
        while time.time() < deadline and not ok:
            time.sleep(0.5)
            try:
                c.subscribe(topic, {'qos': 0})
                ok = True
            except Exception:
                continue
        assert ok, 'resubscription did not succeed within 20 seconds (reconnect failed)'
        c.publish(topic, b'after-resub', qos=0)
        deadline = time.time() + 5.0
        while time.time() < deadline and not any(m.payload == b'after-resub' for m in got):
            time.sleep(0.1)
    finally:
        proc.terminate()
        proc.wait()
    c.disconnect()
    assert any(m.payload == b'after-resub' for m in got), (
        f're-subscribed client did not receive: {[(m.topic, m.payload) for m in got]}'
    )
