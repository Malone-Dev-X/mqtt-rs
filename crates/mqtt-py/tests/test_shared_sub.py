"""Shared subscriptions ($share/<group>/<topic>) use round-robin routing.

Each message goes to one member of a shared group; ordinary subscribers each
receive every matching message.
"""

from __future__ import annotations

import time

import pyrs_mqtt

from conftest import BROKER_URI

URI = BROKER_URI


def _client(cid: str, sub_filter: str) -> tuple[pyrs_mqtt.Client, list]:
    got: list[pyrs_mqtt.Message] = []
    c = pyrs_mqtt.Client(URI, client_id=cid)
    c.set_on_message(lambda m: got.append(m))
    c.connect()
    c.subscribe(sub_filter, {'qos': 1})
    time.sleep(0.3)
    return c, got


def test_shared_group_singles_out_delivery(broker: None) -> None:
    """Two group members receive exactly N messages in total, with work shared fairly."""
    w1, got1 = _client('shared-w1', '$share/pytest-group/pytest/shared/w12')
    w2, got2 = _client('shared-w2', '$share/pytest-group/pytest/shared/w12')
    try:
        pub = pyrs_mqtt.Client(URI, client_id='shared-pub')
        pub.connect()
        for i in range(4):
            pub.publish('pytest/shared/w12', f'job-{i}'.encode(), qos=1)
        deadline = time.time() + 5.0
        while time.time() < deadline and (len(got1) + len(got2)) < 4:
            time.sleep(0.1)
        pub.disconnect()
    finally:
        w1.disconnect()
        w2.disconnect()
    total = len(got1) + len(got2)
    assert total == 4, f'shared group duplicated or dropped: w1={len(got1)} w2={len(got2)}'
    assert got1 and got2, f'round-robin starvation: w1={len(got1)} w2={len(got2)}'


def test_plain_subscribers_each_get_all(broker: None) -> None:
    """Ordinary subscribers each receive every matching message."""
    p1, got1 = _client('plain-p1', 'pytest/plain/each')
    p2, got2 = _client('plain-p2', 'pytest/plain/each')
    try:
        pub = pyrs_mqtt.Client(URI, client_id='plain-pub')
        pub.connect()
        for i in range(2):
            pub.publish('pytest/plain/each', f'm-{i}'.encode(), qos=1)
        deadline = time.time() + 5.0
        while time.time() < deadline and (len(got1) < 2 or len(got2) < 2):
            time.sleep(0.1)
        pub.disconnect()
    finally:
        p1.disconnect()
        p2.disconnect()
    assert len(got1) == 2 and len(got2) == 2, f'plain subscribers must each get all: p1={len(got1)} p2={len(got2)}'
