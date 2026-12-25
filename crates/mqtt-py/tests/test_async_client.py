"""Native AsyncClient coroutine and event-stream behavior."""

from __future__ import annotations

import asyncio

import pyrs_mqtt
import pytest


@pytest.mark.asyncio
async def test_connect_sub_pub_next_disconnect(async_client: pyrs_mqtt.AsyncClient) -> None:
    """Native await connect / subscribe / publish / events.next / disconnect (V5.0)."""
    events = async_client.events()
    await async_client.subscribe('pytest/async/+', {'qos': 1})
    assert await async_client.publish('pytest/async/1', b'async-hello', qos=1) == 0
    got = await asyncio.wait_for(events.next(), timeout=5.0)
    assert got is not None
    assert got.topic == 'pytest/async/1'
    assert got.payload == b'async-hello'


@pytest.mark.asyncio
async def test_publish_properties_subscribe_many_unsubscribe_and_async_iteration(
    async_client: pyrs_mqtt.AsyncClient,
) -> None:
    """All async I/O methods and async iteration work without to_thread."""
    events = async_client.events()
    assert await async_client.subscribe_many([
        ('pytest/async/many/+', {'qos': 1}),
        ('pytest/async/other', {'qos': 2}),
    ]) == [True, True]
    assert (
        await async_client.publish_properties(
            'pytest/async/many/one', b'props', qos=1, retain=False, properties=[('key', 'value')]
        )
        == 0
    )
    messages = []
    async for message in events:
        messages.append(message)
        if len(messages) == 1:
            break
    assert messages[0].topic == 'pytest/async/many/one'
    assert messages[0].payload == b'props'
    assert messages[0].properties == [('key', 'value')]

    await async_client.unsubscribe('pytest/async/many/+')
    await async_client.unsubscribe('pytest/async/other')
    assert await async_client.publish('pytest/async/after-unsub', b'ignored', qos=0) == 0
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(events.next(), timeout=0.2)


@pytest.mark.asyncio
async def test_events_next_returns_none_after_disconnect(broker: None) -> None:
    """Disconnect closes the event stream after queued events are consumed."""
    from conftest import BROKER_URI

    client = pyrs_mqtt.AsyncClient()
    await client.connect(BROKER_URI, 'pytest-async-close')
    events = client.events()
    await client.disconnect()
    assert await asyncio.wait_for(events.next(), timeout=5.0) is None
    with pytest.raises(StopAsyncIteration):
        await events.__anext__()
