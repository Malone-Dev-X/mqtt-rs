"""Python thread, callback, and interpreter attachment contracts.

Blocking methods detach from Python, background callbacks attach safely,
concurrent publishes retain independent replies, and callback exceptions do not
stop delivery. A module-scoped broker uses an available loopback port and the
shared BROKER_BIN executable selection.
"""

from __future__ import annotations

import socket
import subprocess
import threading
import time

import pytest
import pyrs_mqtt

from conftest import BROKER_BIN


# Find an available loopback port to avoid restricted Windows bind addresses.
def _find_free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(('127.0.0.1', 0))
    port = s.getsockname()[1]
    s.close()
    return port


@pytest.fixture(scope='module')
def _loopback_broker() -> object:
    """Start a module-scoped loopback broker and terminate it after the tests."""
    port = _find_free_port()
    uri = f'mqtt://127.0.0.1:{port}'
    proc = subprocess.Popen(
        [BROKER_BIN, 'broker', '--listen', uri, '-q'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    ready = False
    for _ in range(50):
        time.sleep(0.1)
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(0.5)
            s.connect(('127.0.0.1', port))
            s.close()
            ready = True
            break
        except OSError:
            continue
    if not ready:
        proc.terminate()
        proc.wait()
        raise RuntimeError(f'loopback broker did not become ready within 5 seconds: {uri}')
    yield uri
    proc.terminate()
    proc.wait()


def _wait_for(predicate, timeout: float = 5.0, interval: float = 0.02) -> bool:
    """Poll until a predicate is true, allowing background delivery to finish."""
    elapsed = 0.0
    while elapsed < timeout:
        if predicate():
            return True
        time.sleep(interval)
        elapsed += interval
    return False


# Blocking methods release Python.


def test_publish_releases_gil(_loopback_broker: str) -> None:
    """A watcher thread keeps running while publish waits for engine replies.

    Client.publish detaches around recv; holding Python during that wait would
    prevent the watcher from making sustained progress on a GIL-enabled build.
    """
    c = pyrs_mqtt.Client(_loopback_broker, client_id='gil-pub', keep_alive=30)
    c.connect()

    counter = [0]
    stop = threading.Event()

    def _watcher() -> None:
        while not stop.is_set():
            counter[0] += 1

    watcher = threading.Thread(target=_watcher, daemon=True)
    watcher.start()
    try:
        for _ in range(200):
            c.publish('gil/x', b'g', qos=0)
        time.sleep(0.05)
    finally:
        stop.set()
        watcher.join(timeout=5)

    ticks = counter[0]
    c.disconnect()
    assert ticks > 1000, (
        f'watcher made only {ticks} ticks during publish; expected more than 1000 while Python is released'
    )


# Background callbacks attach without deadlocking.


def test_callback_runs_on_background_thread(_loopback_broker: str) -> None:
    """on_message runs Python work on an attached background Rust thread.

    Verify the callback can compute, completes without deadlocking, and runs
    outside the test's main thread.
    """
    main_ident = threading.get_ident()

    c = pyrs_mqtt.Client(_loopback_broker, client_id='gil-cb-bg', keep_alive=30)
    c.connect()
    c.subscribe('gil/cb/bg/#', {'qos': 0})

    fired: dict = {'n': 0, 'ident': 0, 'sum': 0}

    def _on_msg(m: pyrs_mqtt.Message) -> None:
        fired['n'] += 1
        fired['ident'] = threading.get_ident()
        fired['sum'] += sum(1 for _ in m.payload)  # Perform real Python work.

    c.set_on_message(_on_msg)
    c.publish('gil/cb/bg/hello', b'abc', qos=0)

    assert _wait_for(lambda: fired['n'] >= 1), 'on_message did not fire before timeout (possible deadlock)'
    c.disconnect()

    assert fired['ident'] != main_ident, f'callback thread {fired["ident"]} must differ from main thread {main_ident}'
    assert fired['sum'] == 3, f'unexpected callback computation result: sum={fired["sum"]}'


# Multiple Python threads publish through one Client.


def test_two_threads_concurrent_publish(_loopback_broker: str) -> None:
    """Two threads sharing one Client deliver every publish independently.

    Client is Send + Sync. Each publish has its own reply channel while the
    engine serializes commands. Expected deliveries are 2 * PER.
    """
    per = 50
    c = pyrs_mqtt.Client(_loopback_broker, client_id='gil-2t', keep_alive=30)
    c.connect()
    c.subscribe('gil/2t/+', {'qos': 0})

    delivered: list[pyrs_mqtt.Message] = []

    def _on_msg(m: pyrs_mqtt.Message) -> None:
        delivered.append(m)

    c.set_on_message(_on_msg)

    def _pub(thread_id: int) -> None:
        for i in range(per):
            c.publish(f'gil/2t/{thread_id}', f't{thread_id}-{i}'.encode(), qos=0)

    threads = [
        threading.Thread(target=_pub, args=(1,), daemon=True),
        threading.Thread(target=_pub, args=(2,), daemon=True),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)

    # Wait for QoS 0 deliveries before disconnecting and stopping the event loop.
    total = 2 * per
    assert _wait_for(lambda: len(delivered) >= total, timeout=8.0), (
        f'missing concurrent deliveries: expected {total}, received {len(delivered)}'
    )
    c.disconnect()


# Callback exception containment also holds during concurrent delivery.


def test_callback_exception_does_not_stop_delivery(_loopback_broker: str) -> None:
    """An on_message exception does not stop callbacks for later messages."""
    c = pyrs_mqtt.Client(_loopback_broker, client_id='gil-cb-exc', keep_alive=30)
    c.connect()
    c.subscribe('gil/exc/+', {'qos': 0})

    counts = {'cb': 0}

    def _on_msg(m: pyrs_mqtt.Message) -> None:
        counts['cb'] += 1
        if counts['cb'] % 2 == 1:
            raise RuntimeError('callback error')  # Must remain contained by Rust.

    c.set_on_message(_on_msg)
    for i in range(10):
        c.publish(f'gil/exc/{i}', b'x', qos=0)

    assert _wait_for(lambda: counts['cb'] >= 10, timeout=5.0), (
        f'callbacks stopped after an exception: cb={counts["cb"]}'
    )
    c.disconnect()
