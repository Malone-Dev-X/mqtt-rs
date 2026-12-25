"""Functional tests for the installed pyrs_mqtt wheel.

Run from the repository root with pytest crates/mqtt-py/tests/.
Build and install a wheel first. The broker defaults to target/debug/mqtt
(mqtt.exe on Windows); MQTT_TEST_BROKER can select an explicit test executable.
"""

from __future__ import annotations

import socket
import os
import subprocess
import sys
import time
from collections.abc import AsyncIterator, Generator
from pathlib import Path

import pytest
import pytest_asyncio
import pyrs_mqtt

# Loopback port 18830 avoids Windows restrictions observed on 0.0.0.0 and 1883.
BROKER_HOST = '127.0.0.1'
BROKER_PORT = 18830
BROKER_URI = f'mqtt://{BROKER_HOST}:{BROKER_PORT}'
# Repository root relative to crates/mqtt-py/tests/.
PROJECT_ROOT = Path(__file__).resolve().parents[3]
BROKER_BIN = os.environ.get('MQTT_TEST_BROKER') or str(
    PROJECT_ROOT / 'target/debug' / ('mqtt.exe' if sys.platform == 'win32' else 'mqtt')
)


@pytest.fixture(scope='session')
def broker() -> Generator[None, None, None]:
    """Start the session-scoped loopback broker."""
    proc = subprocess.Popen(
        [BROKER_BIN, 'broker', '--listen', f'mqtt://{BROKER_HOST}:{BROKER_PORT}'],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    # Wait for the broker to accept connections.
    for _ in range(50):
        time.sleep(0.1)
        try:
            import socket

            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(0.5)
            s.connect((BROKER_HOST, BROKER_PORT))
            s.close()
            break
        except OSError:
            continue
    else:
        proc.terminate()
        proc.wait()
        raise RuntimeError('broker did not become ready within 5 seconds')
    yield
    proc.terminate()
    proc.wait()


@pytest.fixture
def sync_client(broker: None) -> Generator[pyrs_mqtt.Client, None, None]:
    """Connect a blocking Client and disconnect after the test."""
    c = pyrs_mqtt.Client(
        BROKER_URI,
        client_id='pytest-sync',
        keep_alive=30,
        session_expiry_interval=None,
        receive_maximum=None,
        max_packet_size=None,
        topic_alias_max=None,
    )
    c.connect()
    yield c
    c.disconnect()


@pytest_asyncio.fixture
async def async_client(broker: None) -> AsyncIterator[pyrs_mqtt.AsyncClient]:
    """Connect an AsyncClient and disconnect after the test."""
    c = pyrs_mqtt.AsyncClient(
        session_expiry_interval=None, receive_maximum=None, max_packet_size=None, topic_alias_max=None
    )
    c.set_protocol_version('5.0')
    await c.connect(BROKER_URI, 'pytest-async')
    yield c
    await c.disconnect()
