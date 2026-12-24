"""Both Python facades wait for successful UNSUBACK without stalling events."""

import threading
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout

import pyrs_mqtt
import pytest
from control_peer import ack_peer, receive_messages


@pytest.mark.parametrize('protocol', ['3', '3.1', '4', '3.1.1', '5', '5.0'])
@pytest.mark.parametrize('client_kind', ['sync', 'async'])
@pytest.mark.parametrize('retained_count', [0, 300])
def test_unsubscribe_waits_for_unsuback(protocol: str, client_kind: str, retained_count: int) -> None:
    consumed = threading.Event() if client_kind == 'async' and retained_count else None
    with ack_peer(protocol, 0, retained_count, unsubscribe=True, consumed=consumed) as (uri, received, release_ack):
        client = pyrs_mqtt.Client(uri, client_id='unsuback-sync') if client_kind == 'sync' else pyrs_mqtt.AsyncClient()
        client.set_protocol_version(protocol)
        client.set_connect_timeout(3)
        with ThreadPoolExecutor(max_workers=2) as executor:
            try:
                if client_kind == 'sync':
                    client.connect()
                else:
                    client.connect(uri, 'unsuback-async')
                deliveries = (
                    executor.submit(receive_messages, client.events(), retained_count, consumed)
                    if consumed is not None
                    else None
                )
                pending = executor.submit(client.unsubscribe, 'unsuback/test')
                try:
                    assert received.wait(3), 'broker did not receive UNSUBSCRIBE'
                    with pytest.raises(FutureTimeout):
                        pending.result(timeout=0.05)
                finally:
                    release_ack.set()
                assert pending.result(timeout=3) is None
                if deliveries is not None:
                    deliveries.result(timeout=3)
            finally:
                client.disconnect()


@pytest.mark.parametrize('client_kind', ['sync', 'async'])
@pytest.mark.parametrize('reason', [0x11, 0x87], ids=['no-subscription', 'not-authorized'])
def test_unsubscribe_observes_v5_reason(client_kind: str, reason: int) -> None:
    with ack_peer('5', reason, unsubscribe=True) as (uri, received, release_ack):
        client = pyrs_mqtt.Client(uri, client_id='unsuback-sync') if client_kind == 'sync' else pyrs_mqtt.AsyncClient()
        client.set_protocol_version('5')
        try:
            if client_kind == 'sync':
                client.connect()
            else:
                client.connect(uri, 'unsuback-async')
            release_ack.set()
            if reason == 0x87:
                with pytest.raises(RuntimeError, match='unsubscription') as error:
                    client.unsubscribe('unsuback/test')
                assert 'NotAuthorized' in str(error.value)
            else:
                assert client.unsubscribe('unsuback/test') is None
            assert received.is_set()
        finally:
            client.disconnect()
