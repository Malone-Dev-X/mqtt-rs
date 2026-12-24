"""One-shot publish.single and publish.multiple helpers."""

from __future__ import annotations

import socket
import time

import pyrs_mqtt
import pytest

from conftest import BROKER_URI


# Public helper API.


def test_publish_module_exists() -> None:
    """The publish submodule is exposed."""
    assert hasattr(pyrs_mqtt, 'publish'), 'pyrs_mqtt.publish not found'
    assert hasattr(pyrs_mqtt.publish, 'single'), 'publish.single not found'
    assert hasattr(pyrs_mqtt.publish, 'multiple'), 'publish.multiple not found'


def test_single_signature() -> None:
    """single retains its topic, payload, QoS, retain, broker, and timeout arguments."""
    import inspect

    sig = inspect.signature(pyrs_mqtt.publish.single)
    params = list(sig.parameters.keys())
    assert 'topic' in params
    assert 'payload' in params
    assert 'qos' in params
    assert 'retain' in params
    assert 'broker' in params
    assert 'connect_timeout' in params


def test_multiple_signature() -> None:
    """multiple retains its messages, broker, and timeout arguments."""
    import inspect

    sig = inspect.signature(pyrs_mqtt.publish.multiple)
    params = list(sig.parameters.keys())
    assert 'messages' in params
    assert 'broker' in params
    assert 'connect_timeout' in params


# Single-message behavior.


def test_single_publishes(broker: None) -> None:
    """A subscriber receives the message published by single."""
    received: list[pyrs_mqtt.Message] = []

    def on_msg(m: pyrs_mqtt.Message) -> None:
        received.append(m)

    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-single-listener')
    c.set_on_message(on_msg)
    c.connect()
    c.subscribe('pytest/single/+', {'qos': 0})

    pyrs_mqtt.publish.single('pytest/single/1', b'hello-single', broker=BROKER_URI)

    time.sleep(1.0)
    c.disconnect()
    assert len(received) == 1, f'single not received: {received}'
    assert received[0].topic == 'pytest/single/1'
    assert received[0].payload == b'hello-single'


def test_single_with_qos_and_retain(broker: None) -> None:
    """single accepts QoS and retain arguments."""
    received: list[pyrs_mqtt.Message] = []

    def on_msg(m: pyrs_mqtt.Message) -> None:
        received.append(m)

    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-single-qr')
    c.set_on_message(on_msg)
    c.connect()
    c.subscribe('pytest/single/qr', {'qos': 1})

    pyrs_mqtt.publish.single('pytest/single/qr', b'retained-msg', qos=1, retain=True, broker=BROKER_URI)

    time.sleep(1.0)
    c.disconnect()
    assert len(received) == 1, f'single qos/retain not received: {received}'
    assert received[0].qos == 1
    # This assertion checks message content, independently of retain handling.
    assert received[0].payload == b'retained-msg'


def test_single_default_broker(broker: None) -> None:
    """single defaults to mqtt://127.0.0.1:1883.

    Skip without a reachable broker on 1883: the session broker uses 18830,
    and Windows may reject port 1883 with error 10013. The subscriber also
    connects to 1883 so the default-broker round trip is observed consistently.
    """
    host, port = '127.0.0.1', 1883
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    probe.settimeout(0.5)
    try:
        probe.connect((host, port))
    except OSError:
        probe.close()
        pytest.skip(f'no broker on default endpoint {host}:{port} (1883 may be unavailable locally)')
    probe.close()

    default_uri = f'mqtt://{host}:{port}'
    received: list[pyrs_mqtt.Message] = []

    def on_msg(m: pyrs_mqtt.Message) -> None:
        received.append(m)

    c = pyrs_mqtt.Client(default_uri, client_id='py-single-def')
    c.set_on_message(on_msg)
    c.connect()
    c.subscribe('pytest/single/def', {'qos': 0})

    # Omit broker to exercise the default endpoint.
    pyrs_mqtt.publish.single('pytest/single/def', b'default-broker')

    time.sleep(1.0)
    c.disconnect()
    assert len(received) == 1, f'single default broker not received: {received}'


# Multiple-message behavior.


def test_multiple_publishes(broker: None) -> None:
    """A subscriber receives every message published by multiple."""
    received: list[pyrs_mqtt.Message] = []

    def on_msg(m: pyrs_mqtt.Message) -> None:
        received.append(m)

    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-multi-listener')
    c.set_on_message(on_msg)
    c.connect()
    c.subscribe('pytest/multi/#', {'qos': 0})

    pyrs_mqtt.publish.multiple(
        [
            ('pytest/multi/a', b'msg-a', 0, False),
            ('pytest/multi/b', b'msg-b', 1, False),
            ('pytest/multi/c', b'msg-c', 0, True),
        ],
        broker=BROKER_URI,
    )

    time.sleep(1.5)
    c.disconnect()
    assert len(received) == 3, f'multiple not fully received: {received}'
    topics = {m.topic for m in received}
    assert topics == {'pytest/multi/a', 'pytest/multi/b', 'pytest/multi/c'}


def test_multiple_empty_list(broker: None) -> None:
    """multiple accepts an empty message list."""
    pyrs_mqtt.publish.multiple([], broker=BROKER_URI)


# Timeout forwarding and error causes.


def test_single_accepts_connect_timeout(broker: None) -> None:
    """single accepts connect_timeout when the broker is reachable."""
    received: list[pyrs_mqtt.Message] = []

    def on_msg(m: pyrs_mqtt.Message) -> None:
        received.append(m)

    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-single-ct')
    c.set_on_message(on_msg)
    c.connect()
    c.subscribe('pytest/single/ct', {'qos': 0})

    pyrs_mqtt.publish.single('pytest/single/ct', b'with-timeout', connect_timeout=5, broker=BROKER_URI)

    time.sleep(1.0)
    c.disconnect()
    assert len(received) == 1, f'single with connect_timeout not received: {received}'


def test_single_invalid_qos_error_cause_chain(broker: None) -> None:
    """Invalid QoS keeps the protocol source as the Python exception's cause.

    single(qos=9) produces a QosParseErr with a ProtoError source; runtime
    conversion attaches each original source through __cause__.
    """
    with pytest.raises(RuntimeError) as excinfo:
        pyrs_mqtt.publish.single('pytest/single/badqos', b'x', qos=9, broker=BROKER_URI)
    exc = excinfo.value
    assert 'invalid qos 9' in str(exc)
    assert exc.__cause__ is not None, 'publish errors must preserve their source cause chain'
    assert 'protocol' in str(exc.__cause__).lower()
