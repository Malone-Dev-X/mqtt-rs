"""MQTT 3.1.1 interoperability between paho-mqtt and the mqtt-rs broker."""

from __future__ import annotations

import time

import paho.mqtt.client as mqtt
import pytest

from conftest import BROKER_HOST, BROKER_PORT


def test_paho_qos1_roundtrip(broker: None) -> None:
    """paho-mqtt subscribes, publishes at QoS 1, and receives its own message."""
    received: list[tuple[str, bytes, int, bool]] = []

    def on_connect(client, userdata, flags, rc, properties=None):
        assert rc == 0, rc

    def on_message(client, userdata, msg):
        received.append((msg.topic, msg.payload, msg.qos, msg.retain))

    def on_publish(client, userdata, mid, properties=None, reason_code=None):
        pass

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='pytest-paho')
    client.on_connect = on_connect
    client.on_message = on_message
    client.on_publish = on_publish

    client.connect(BROKER_HOST, BROKER_PORT, keepalive=30)
    client.loop_start()
    client.subscribe('pytest/paho/+', qos=1)
    time.sleep(0.5)
    client.publish('pytest/paho/temp', payload=b'22.5', qos=1, retain=True)
    time.sleep(1.0)
    client.loop_stop()
    client.disconnect()

    assert received, 'paho: no message received from broker'
    assert any(t == 'pytest/paho/temp' and p == b'22.5' for t, p, q, r in received), received
