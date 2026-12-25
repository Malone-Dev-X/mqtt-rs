"""Both bindings wait for SUBACK before returning and invoking subscription callbacks."""

from __future__ import annotations

import asyncio
import threading

import pyrs_mqtt
import pytest
from async_support import resolve
from control_peer import ack_peer, receive_messages


@pytest.mark.asyncio
@pytest.mark.parametrize('protocol', ['3', '3.1', '4', '3.1.1', '5', '5.0'])
@pytest.mark.parametrize('client_kind', ['sync', 'async'])
@pytest.mark.parametrize(
    ('accepted', 'retained_count'),
    [(True, 0), (False, 0), (True, 300)],
    ids=['granted', 'rejected', 'retained-before-ack'],
)
async def test_subscribe_waits_for_suback(protocol: str, client_kind: str, accepted: bool, retained_count: int) -> None:
    reason = 1 if accepted else (0x87 if protocol in ('5', '5.0') else 0x80)
    consumed = threading.Event() if client_kind == 'async' and retained_count else None
    with ack_peer(protocol, reason, retained_count, consumed=consumed) as (uri, subscribed, release_ack):
        callback = threading.Event()
        client = pyrs_mqtt.Client(uri, client_id='suback-sync') if client_kind == 'sync' else pyrs_mqtt.AsyncClient()
        client.set_protocol_version(protocol)
        client.set_connect_timeout(3)
        client.set_on_subscribe(lambda _topic, _qos: callback.set())
        try:
            await resolve(client.connect() if client_kind == 'sync' else client.connect(uri, 'suback-async'))
            deliveries = (
                asyncio.create_task(receive_messages(client.events(), retained_count, consumed))
                if consumed is not None
                else None
            )
            async def call_subscribe():
                if client_kind == 'sync':
                    return await asyncio.to_thread(client.subscribe, 'suback/test', {'qos': 1})
                return await client.subscribe('suback/test', {'qos': 1})

            pending = asyncio.create_task(call_subscribe())
            await asyncio.sleep(0)
            assert subscribed.wait(3), 'broker did not receive SUBSCRIBE'
            await asyncio.sleep(0.05)
            assert not pending.done(), 'subscribe returned before SUBACK'
            assert not callback.is_set(), 'callback fired before SUBACK'
            release_ack.set()
            if accepted:
                await asyncio.wait_for(pending, timeout=3)
                assert callback.wait(3), 'on_subscribe did not run after SUBACK'
            else:
                with pytest.raises(RuntimeError, match='subscription'):
                    await asyncio.wait_for(pending, timeout=3)
                assert not callback.is_set(), 'callback fired for a rejected subscription'
            if deliveries is not None:
                await asyncio.wait_for(deliveries, timeout=3)
        finally:
            await resolve(client.disconnect())
