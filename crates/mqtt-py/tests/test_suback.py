"""Both bindings wait for SUBACK before returning and invoking subscription callbacks."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout

import pyrs_mqtt
import pytest
from control_peer import ack_peer, receive_messages


@pytest.mark.parametrize('protocol', ['3', '3.1', '4', '3.1.1', '5', '5.0'])
@pytest.mark.parametrize('client_kind', ['sync', 'async'])
@pytest.mark.parametrize(
    ('accepted', 'retained_count'),
    [(True, 0), (False, 0), (True, 300)],
    ids=['granted', 'rejected', 'retained-before-ack'],
)
def test_subscribe_waits_for_suback(protocol: str, client_kind: str, accepted: bool, retained_count: int) -> None:
    reason = 1 if accepted else (0x87 if protocol in ('5', '5.0') else 0x80)
    consumed = threading.Event() if client_kind == 'async' and retained_count else None
    with ack_peer(protocol, reason, retained_count, consumed=consumed) as (uri, subscribed, release_ack):
        callback = threading.Event()
        client = pyrs_mqtt.Client(uri, client_id='suback-sync') if client_kind == 'sync' else pyrs_mqtt.AsyncClient()
        client.set_protocol_version(protocol)
        client.set_connect_timeout(3)
        client.set_on_subscribe(lambda _topic, _qos: callback.set())
        with ThreadPoolExecutor(max_workers=2) as executor:
            try:
                if client_kind == 'sync':
                    client.connect()
                else:
                    client.connect(uri, 'suback-async')
                deliveries = (
                    executor.submit(receive_messages, client.events(), retained_count, consumed)
                    if consumed is not None
                    else None
                )
                result = executor.submit(client.subscribe, 'suback/test', {'qos': 1})
                try:
                    assert subscribed.wait(3), 'broker did not receive SUBSCRIBE'
                    with pytest.raises(FutureTimeout):
                        result.result(timeout=0.05)
                    assert not callback.is_set(), 'callback fired before SUBACK'
                finally:
                    release_ack.set()
                if accepted:
                    result.result(timeout=3)
                    assert callback.wait(3), 'on_subscribe did not run after SUBACK'
                else:
                    with pytest.raises(RuntimeError, match='subscription'):
                        result.result(timeout=3)
                    assert not callback.is_set(), 'callback fired for a rejected subscription'
                if deliveries is not None:
                    deliveries.result(timeout=3)
            finally:
                client.disconnect()
