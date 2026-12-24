"""MQTT 5 subscription options."""

from __future__ import annotations

import time

import pyrs_mqtt

from conftest import BROKER_URI


def _make_v5_client(client_id: str) -> pyrs_mqtt.Client:
    c = pyrs_mqtt.Client(
        BROKER_URI,
        client_id=client_id,
        keep_alive=30,
        session_expiry_interval=None,
        receive_maximum=None,
        max_packet_size=None,
        topic_alias_max=None,
    )
    c.set_protocol_version('5.0')
    return c


def test_subscribe_many_batch() -> None:
    """subscribe_many subscribes multiple MQTT 3.1.1 filters."""
    c = pyrs_mqtt.Client(
        BROKER_URI,
        client_id='pytest-many',
        keep_alive=30,
        session_expiry_interval=None,
        receive_maximum=None,
        max_packet_size=None,
        topic_alias_max=None,
    )
    received: list[tuple[str, int]] = []

    def on_msg(m: pyrs_mqtt.Message) -> None:
        received.append((m.topic, m.qos))

    c.set_on_message(on_msg)
    c.connect()
    ok = c.subscribe_many([('pytest/many/a', {'qos': 0}), ('pytest/many/b', {'qos': 1}), ('pytest/many/c', {'qos': 2})])
    assert ok == [True, True, True], ok
    for t, q in [('pytest/many/a', 0), ('pytest/many/b', 1), ('pytest/many/c', 2)]:
        c.publish(t, f'msg-{t}'.encode(), qos=q)
    time.sleep(1.0)
    topics = sorted(t for t, _ in received)
    assert topics == ['pytest/many/a', 'pytest/many/b', 'pytest/many/c'], topics
    c.disconnect()


def test_retain_handling_0_delivers_retained() -> None:
    """retain_handling=0 delivers retained messages on subscription."""
    c = _make_v5_client('pytest-rh0')
    received: list[tuple[str, bytes, bool]] = []

    def on_msg(m: pyrs_mqtt.Message) -> None:
        received.append((m.topic, m.payload, m.retain))

    c.set_on_message(on_msg)
    c.connect()
    c.publish('pytest/rh0/x', b'retained', qos=1, retain=True)
    time.sleep(0.5)
    c2 = _make_v5_client('pytest-rh0b')
    received2: list[tuple[str, bytes, bool]] = []

    def on_msg2(m: pyrs_mqtt.Message) -> None:
        received2.append((m.topic, m.payload, m.retain))

    c2.set_on_message(on_msg2)
    c2.connect()
    c2.subscribe('pytest/rh0/x', {'qos': 1, 'retain_handling': 0})
    time.sleep(0.8)
    assert any(t == 'pytest/rh0/x' and p == b'retained' for t, p, r in received2), received2
    c2.disconnect()
    c.disconnect()


def test_retain_handling_2_no_deliver_retained() -> None:
    """retain_handling=2 suppresses retained messages on subscription."""
    c = _make_v5_client('pytest-rh2')
    c.connect()
    c.publish('pytest/rh2/y', b'retained2', qos=1, retain=True)
    time.sleep(0.5)
    c2 = _make_v5_client('pytest-rh2b')
    received2: list[tuple[str, bytes]] = []

    def on_msg2(m: pyrs_mqtt.Message) -> None:
        received2.append((m.topic, m.payload))

    c2.set_on_message(on_msg2)
    c2.connect()
    c2.subscribe('pytest/rh2/y', {'qos': 1, 'retain_handling': 2})
    time.sleep(0.8)
    assert all(t != 'pytest/rh2/y' for t, _ in received2), received2
    c2.disconnect()
    c.disconnect()


def test_retain_as_published_true() -> None:
    """retain_as_published=true preserves the retain flag on delivery."""
    c = _make_v5_client('pytest-rap')
    received: list[tuple[str, bool]] = []

    def on_msg(m: pyrs_mqtt.Message) -> None:
        received.append((m.topic, m.retain))

    c.set_on_message(on_msg)
    c.connect()
    c.subscribe('pytest/rap/z', {'qos': 1, 'retain_as_published': True})
    time.sleep(0.3)
    c.publish('pytest/rap/z', b'rap-msg', qos=1, retain=True)
    time.sleep(0.8)
    assert any(t == 'pytest/rap/z' and r is True for t, r in received), received
    c.disconnect()


def test_no_local_true() -> None:
    """no_local=true suppresses self-published messages while allowing other publishers."""
    cA = _make_v5_client('pytest-nl-a')
    receivedA: list[tuple[str, bytes]] = []

    def on_msgA(m: pyrs_mqtt.Message) -> None:
        receivedA.append((m.topic, m.payload))

    cA.set_on_message(on_msgA)
    cA.connect()
    cA.subscribe('pytest/nl/w', {'qos': 1, 'no_local': True})
    time.sleep(0.3)
    cA.publish('pytest/nl/w', b'from-self', qos=1)
    time.sleep(0.5)
    cB = _make_v5_client('pytest-nl-b')
    cB.connect()
    cB.publish('pytest/nl/w', b'from-other', qos=1)
    time.sleep(0.8)
    cB.disconnect()
    assert ('pytest/nl/w', b'from-self') not in receivedA, receivedA
    assert ('pytest/nl/w', b'from-other') in receivedA, receivedA
    cA.disconnect()


def test_subscription_id() -> None:
    """subscription_id=42 is accepted on subscription."""
    c = _make_v5_client('pytest-sid')
    c.connect()
    c.subscribe('pytest/sid/k', {'qos': 1, 'subscription_id': 42})
    time.sleep(0.3)
    c.publish('pytest/sid/k', b'sid-msg', qos=1)
    time.sleep(0.8)
    c.disconnect()
