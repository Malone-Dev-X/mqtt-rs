"""Last Will delivery after a client exits without sending DISCONNECT.

The child uses the current environment's Python and installed wheel. Abrupt
process exit closes TCP without DISCONNECT, triggering the broker's Will path.
"""

from __future__ import annotations

import subprocess
import sys
import time

import pyrs_mqtt

from conftest import BROKER_URI

URI = BROKER_URI
WILL_TOPIC = 'pytest/lwt/child'
CHILD_SCRIPT = f"""
import os
import threading
import pyrs_mqtt
c = pyrs_mqtt.Client({URI!r}, client_id='lwt-child',
                     will=({WILL_TOPIC!r}, b'child-was-here', 1, False))
ready = threading.Event()
c.set_on_connect(ready.set)
c.connect()
assert ready.wait(5)
os._exit(0)  # Bypass Python finalization and the driver's graceful command-channel close.
"""


def test_lwt_delivered_on_abnormal_exit(broker: None) -> None:
    got: list[pyrs_mqtt.Message] = []
    sub = pyrs_mqtt.Client(URI, client_id='lwt-watcher')
    sub.set_on_message(lambda m: got.append(m))
    sub.connect()
    sub.subscribe(WILL_TOPIC, {'qos': 1})
    time.sleep(0.3)  # Subscribe before the Last Will can be published.

    child = subprocess.run([sys.executable, '-c', CHILD_SCRIPT], timeout=30)
    assert child.returncode == 0, 'child exited abnormally for the wrong reason'

    deadline = time.time() + 10.0
    while time.time() < deadline and not any(m.payload == b'child-was-here' for m in got):
        time.sleep(0.1)
    sub.disconnect()
    assert any(m.payload == b'child-was-here' for m in got), (
        f'LWT not published on abnormal exit: {[(m.topic, m.payload) for m in got]}'
    )
