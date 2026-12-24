"""Legacy MQTT 3.1 (MQIsdp/3) round trips using aliases 3 and 3.1.

parse_protocol_version maps 3/3.1 to V31, 4/3.1.1 to V311, and 5/5.0 to V5.
Rust helper, broker integration, and codec tests cover parsing and wire recognition.
"""

from __future__ import annotations

import time

import pyrs_mqtt
import pytest
from conftest import BROKER_URI

URI = BROKER_URI


@pytest.mark.parametrize('protocol', ['3', '3.1'])
def test_mqtt31_connect_and_roundtrip(broker: None, protocol: str) -> None:
    """Both legacy aliases connect, subscribe, and receive a QoS 1 publish."""
    got: list[pyrs_mqtt.Message] = []
    c = pyrs_mqtt.Client(URI, client_id='mqtt31-py')
    c.set_protocol_version(protocol)
    c.set_on_message(lambda m: got.append(m))
    c.connect()
    c.subscribe('pytest/mqtt31', {'qos': 1})
    c.publish('pytest/mqtt31', b'v31-hello', qos=1)
    deadline = time.time() + 5.0
    while time.time() < deadline and not any(m.payload == b'v31-hello' for m in got):
        time.sleep(0.1)
    c.disconnect()
    assert any(m.payload == b'v31-hello' for m in got), f'v3.1 roundtrip failed: {[(m.topic, m.payload) for m in got]}'


def test_mqtt31_unsupported_value_rejected(broker: None) -> None:
    """Unsupported protocol versions raise ValueError without silently falling back."""
    c = pyrs_mqtt.Client(URI, client_id='mqtt31-bad')
    for bad in ('2', '6', '3.2', ''):
        try:
            c.set_protocol_version(bad)
            raise AssertionError(f'{bad!r} should be rejected')
        except ValueError:
            pass
