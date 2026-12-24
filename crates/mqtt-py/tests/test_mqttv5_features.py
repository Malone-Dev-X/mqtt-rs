"""MQTT 5 User Property round trips and constructor capabilities.

Protocol aliases 3.1/3 select legacy MQTT 3.1, 3.1.1/4 select MQTT 3.1.1,
and 5.0/5 select MQTT 5.0.
"""

from __future__ import annotations

import time

import pyrs_mqtt

from conftest import BROKER_URI

URI = BROKER_URI


def test_v5_user_properties_roundtrip(broker: None) -> None:
    """User Properties survive broker routing in the received Message.properties."""
    sub = pyrs_mqtt.Client(URI, client_id='v5-sub')
    sub.set_protocol_version('5.0')
    got: list[pyrs_mqtt.Message] = []
    sub.set_on_message(lambda m: got.append(m))
    sub.connect()
    sub.subscribe('pytest/v5/props', {'qos': 1})
    time.sleep(0.3)

    pub = pyrs_mqtt.Client(URI, client_id='v5-pub')
    pub.set_protocol_version('5.0')
    pub.connect()
    pub.publish_properties('pytest/v5/props', b'body', 1, False, [('sensor-id', 'a1')])
    time.sleep(1.0)

    sub.disconnect()
    pub.disconnect()
    assert any(m.payload == b'body' for m in got), f'v5 message not delivered: {got}'
    msg = next(m for m in got if m.payload == b'body')
    assert ('sensor-id', 'a1') in msg.properties, f'user property lost: {msg.properties}'


def test_v5_constructor_options_accepted(broker: None) -> None:
    """MQTT 5 constructor capabilities preserve the connect/subscribe/publish flow."""
    c = pyrs_mqtt.Client(
        URI,
        client_id='v5-opts',
        session_expiry_interval=3600,
        receive_maximum=100,
        max_packet_size=128,
        topic_alias_max=4,
    )
    c.set_protocol_version('5.0')
    got: list[pyrs_mqtt.Message] = []
    c.set_on_message(lambda m: got.append(m))
    c.connect()
    c.subscribe('pytest/v5/opts', {'qos': 0})
    c.publish('pytest/v5/opts', b'ok', qos=0)
    time.sleep(0.5)
    c.disconnect()
    assert any(m.payload == b'ok' for m in got), f'v5 opts client not working: {got}'
