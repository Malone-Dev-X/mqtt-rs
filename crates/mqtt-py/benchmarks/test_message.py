"""pytest-codspeed benchmarks for Python/Rust message boundary CPU paths."""

from __future__ import annotations

import pyrs_mqtt


def test_message_create_small(benchmark) -> None:
    msg = benchmark(lambda: pyrs_mqtt.Message('bench/small', b'x' * 128, qos=1))
    assert msg.topic == 'bench/small'
    assert msg.qos == 1
    assert msg.bytes() == b'x' * 128


def test_message_create_large_properties(benchmark) -> None:
    props = [(f'k{i}', 'v' * 16) for i in range(16)]
    payload = b'p' * 65536
    msg = benchmark(lambda: pyrs_mqtt.Message('bench/large', payload, qos=2, retain=True, properties=props))
    assert msg.payload == payload
    assert msg.properties == props
    assert msg.retain is True


def test_message_bytes_copy(benchmark) -> None:
    payload = b'q' * 65536
    msg = pyrs_mqtt.Message('bench/bytes', payload)
    out = benchmark(msg.bytes)
    assert out == payload


def test_message_property_access(benchmark) -> None:
    msg = pyrs_mqtt.Message('bench/props', b'data', qos=1, properties=[('k', 'v')])
    values = benchmark(lambda: (msg.topic, msg.payload, msg.qos, msg.retain, msg.properties))
    assert values == ('bench/props', b'data', 1, False, [('k', 'v')])
