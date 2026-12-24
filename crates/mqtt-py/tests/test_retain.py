"""Retained messages deliver the latest value to new subscribers; empty payloads clear it."""

from __future__ import annotations

import threading
import time

import pyrs_mqtt

from conftest import BROKER_URI

PREFIX = 'pytest/retain'


def _publish_callbacks(client: pyrs_mqtt.Client, expected: int) -> tuple[threading.Event, list]:
    completed = threading.Event()
    received: list[pyrs_mqtt.Message] = []

    def on_publish(message: pyrs_mqtt.Message) -> None:
        received.append(message)
        if len(received) == expected:
            completed.set()

    client.set_on_publish(on_publish)
    return completed, received


def test_retain_roundtrip(broker: None) -> None:
    """A new subscriber receives the retained value without waiting for another publish."""
    topic = f'{PREFIX}/roundtrip'

    publisher = pyrs_mqtt.Client(BROKER_URI, client_id='retain-pub')
    completed, received = _publish_callbacks(publisher, 1)
    publisher.connect()
    publisher.publish(topic, b'last-value', qos=1, retain=True)
    assert completed.wait(3), f'publish completion timed out: {received}'
    publisher.disconnect()

    late = pyrs_mqtt.Client(BROKER_URI, client_id='retain-late')
    got: list[pyrs_mqtt.Message] = []
    late.set_on_message(lambda m: got.append(m))
    late.connect()
    late.subscribe(topic, {'qos': 1})
    time.sleep(0.5)
    late.disconnect()
    assert any(m.payload == b'last-value' for m in got), f'retained not delivered on subscribe: {got}'


def test_retain_clear_with_empty_payload(broker: None) -> None:
    """An empty retained publish clears the value for subsequent subscribers."""
    topic = f'{PREFIX}/clear'

    p1 = pyrs_mqtt.Client(BROKER_URI, client_id='retain-c1')
    completed, received = _publish_callbacks(p1, 2)
    p1.connect()
    p1.publish(topic, b'stale', qos=1, retain=True)
    p1.publish(topic, b'', qos=1, retain=True)  # Clear the retained value.
    assert completed.wait(3), f'publish completions timed out: {received}'
    p1.disconnect()

    late = pyrs_mqtt.Client(BROKER_URI, client_id='retain-c2')
    got: list[pyrs_mqtt.Message] = []
    late.set_on_message(lambda m: got.append(m))
    late.connect()
    late.subscribe(topic, {'qos': 1})
    time.sleep(0.5)
    late.disconnect()
    assert not any(m.payload == b'stale' for m in got), f'stale retained value survived clear: {got}'
