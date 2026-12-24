"""Blocking Client functionality with MQTT 3.1.1 and MQTT 5."""

from __future__ import annotations

import time

import pyrs_mqtt
import pytest

from conftest import BROKER_URI


def test_connect_sub_pub_disconnect_on_message(sync_client: pyrs_mqtt.Client) -> None:
    """Connect, subscribe, publish, receive a callback, and disconnect with MQTT 3.1.1."""
    received: list[tuple[str, str, int, bool]] = []

    def on_msg(m: pyrs_mqtt.Message) -> None:
        received.append((m.topic, m.payload.decode(), m.qos, m.retain))

    sync_client.set_on_message(on_msg)
    sync_client.subscribe('pytest/sync/+', {'qos': 1})
    sync_client.publish('pytest/sync/1', b'hello', qos=1)
    time.sleep(1.0)
    assert ('pytest/sync/1', 'hello', 1, False) in received, received


def test_qos_0_1_2_retain(sync_client: pyrs_mqtt.Client) -> None:
    """QoS 0/1/2 and retain preserve the latest delivered QoS with MQTT 3.1.1."""
    received: list[tuple[str, int]] = []

    def on_qos(m: pyrs_mqtt.Message) -> None:
        received.append((m.topic, m.qos))

    c = pyrs_mqtt.Client(
        BROKER_URI,
        client_id='pytest-qos',
        keep_alive=30,
        session_expiry_interval=None,
        receive_maximum=None,
        max_packet_size=None,
        topic_alias_max=None,
    )
    c.set_on_message(on_qos)
    c.connect()
    c.subscribe('pytest/qos/#', {'qos': 2})
    for q in (0, 1, 2):
        c.publish(f'pytest/qos/{q}', f'm{q}'.encode(), qos=q, retain=True)
    time.sleep(1.5)
    c.disconnect()
    last = {t: q for t, q in received}
    assert last.get('pytest/qos/0') == 0
    assert last.get('pytest/qos/1') == 1
    assert last.get('pytest/qos/2') == 2


def test_context_manager(sync_client: pyrs_mqtt.Client) -> None:
    """Leaving the context manager disconnects the MQTT 3.1.1 client."""
    received: list[str] = []

    def on_cm(m: pyrs_mqtt.Message) -> None:
        received.append(m.topic)

    c = pyrs_mqtt.Client(
        BROKER_URI,
        client_id='pytest-cm',
        keep_alive=30,
        session_expiry_interval=None,
        receive_maximum=None,
        max_packet_size=None,
        topic_alias_max=None,
    )
    c.set_on_message(on_cm)
    with c:
        c.connect()
        c.subscribe('pytest/cm/+', {'qos': 1})
        c.publish('pytest/cm/x', b'ctx', qos=1)
        time.sleep(1.0)
    assert 'pytest/cm/x' in received, received


def test_publish_properties_user_property(sync_client: pyrs_mqtt.Client) -> None:
    """publish_properties delivers MQTT 5 User Properties."""
    # The shared fixture uses MQTT 3.1.1; construct an MQTT 5 client.
    c = pyrs_mqtt.Client(
        BROKER_URI,
        client_id='pytest-prop',
        keep_alive=30,
        session_expiry_interval=None,
        receive_maximum=None,
        max_packet_size=None,
        topic_alias_max=None,
    )
    c.set_protocol_version('5.0')
    received: list[tuple[str, list[tuple[str, str]]]] = []

    def on_prop(m: pyrs_mqtt.Message) -> None:
        received.append((m.topic, m.properties))

    c.set_on_message(on_prop)
    c.connect()
    c.subscribe('pytest/prop/+', {'qos': 1})
    c.publish_properties('pytest/prop/a', b'props', qos=1, retain=False, properties=[('user-key', 'user-val')])
    time.sleep(1.0)
    c.disconnect()
    assert len(received) == 1, received
    assert ('user-key', 'user-val') in received[0][1], received
