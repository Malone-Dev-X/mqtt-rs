"""Both Python facades wait for successful UNSUBACK without stalling events."""

import asyncio
import threading

import pyrs_mqtt
import pytest
from async_support import resolve
from control_peer import ack_peer, receive_messages


@pytest.mark.asyncio
@pytest.mark.parametrize('protocol', ['3', '3.1', '4', '3.1.1', '5', '5.0'])
@pytest.mark.parametrize('client_kind', ['sync', 'async'])
@pytest.mark.parametrize('retained_count', [0, 300])
async def test_unsubscribe_waits_for_unsuback(protocol: str, client_kind: str, retained_count: int) -> None:
    consumed = threading.Event() if client_kind == 'async' and retained_count else None
    with ack_peer(protocol, 0, retained_count, unsubscribe=True, consumed=consumed) as (uri, received, release_ack):
        client = pyrs_mqtt.Client(uri, client_id='unsuback-sync') if client_kind == 'sync' else pyrs_mqtt.AsyncClient()
        client.set_protocol_version(protocol)
        client.set_connect_timeout(3)
        try:
            await resolve(client.connect() if client_kind == 'sync' else client.connect(uri, 'unsuback-async'))
            deliveries = (
                asyncio.create_task(receive_messages(client.events(), retained_count, consumed))
                if consumed is not None
                else None
            )
            async def call_unsubscribe():
                if client_kind == 'sync':
                    return await asyncio.to_thread(client.unsubscribe, 'unsuback/test')
                return await client.unsubscribe('unsuback/test')

            pending = asyncio.create_task(call_unsubscribe())
            await asyncio.sleep(0)
            assert received.wait(3), 'broker did not receive UNSUBSCRIBE'
            await asyncio.sleep(0.05)
            assert not pending.done(), 'unsubscribe returned before UNSUBACK'
            release_ack.set()
            assert await asyncio.wait_for(pending, timeout=3) is None
            if deliveries is not None:
                await asyncio.wait_for(deliveries, timeout=3)
        finally:
            await resolve(client.disconnect())


@pytest.mark.asyncio
@pytest.mark.parametrize('client_kind', ['sync', 'async'])
@pytest.mark.parametrize('reason', [0x11, 0x87], ids=['no-subscription', 'not-authorized'])
async def test_unsubscribe_observes_v5_reason(client_kind: str, reason: int) -> None:
    with ack_peer('5', reason, unsubscribe=True) as (uri, received, release_ack):
        client = pyrs_mqtt.Client(uri, client_id='unsuback-sync') if client_kind == 'sync' else pyrs_mqtt.AsyncClient()
        client.set_protocol_version('5')
        try:
            await resolve(client.connect() if client_kind == 'sync' else client.connect(uri, 'unsuback-async'))
            release_ack.set()
            if reason == 0x87:
                with pytest.raises(RuntimeError, match='unsubscription') as error:
                    await resolve(client.unsubscribe('unsuback/test'))
                assert 'NotAuthorized' in str(error.value)
            else:
                assert await resolve(client.unsubscribe('unsuback/test')) is None
            assert received.is_set()
        finally:
            await resolve(client.disconnect())
