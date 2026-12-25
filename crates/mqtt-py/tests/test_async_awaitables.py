"""Focused native asyncio concurrency, cancellation, and iteration regressions."""

from __future__ import annotations

import asyncio
import socket
import threading
import time

import pyrs_mqtt
import pytest
from conftest import BROKER_URI
from control_peer import ack_peer, recv_packet


@pytest.mark.asyncio
async def test_concurrent_gather_publish_subscribe_and_events(broker: None) -> None:
    """Concurrent awaits complete independently with matching replies and events."""
    client = pyrs_mqtt.AsyncClient()
    await client.connect(BROKER_URI, 'async-gather')
    events = client.events()
    try:
        subscribed = await asyncio.gather(
            client.subscribe('pytest/gather/a', {'qos': 1}), client.subscribe('pytest/gather/b', {'qos': 2})
        )
        assert subscribed == [None, None]
        statuses = await asyncio.gather(
            client.publish('pytest/gather/a', b'a', qos=1), client.publish('pytest/gather/b', b'b', qos=2)
        )
        assert statuses == [0, 0]
        received = [await asyncio.wait_for(events.next(), timeout=5.0) for _ in range(2)]
        assert {message.topic for message in received} == {'pytest/gather/a', 'pytest/gather/b'}
        await asyncio.gather(client.unsubscribe('pytest/gather/a'), client.unsubscribe('pytest/gather/b'))
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_pending_subscribe_keeps_event_loop_responsive() -> None:
    """A delayed SUBACK does not block other asyncio tasks."""
    with ack_peer('5', 1) as (uri, subscribed, release_ack):
        client = pyrs_mqtt.AsyncClient()
        client.set_protocol_version('5')
        client.set_connect_timeout(3)
        await client.connect(uri, 'async-responsive')
        try:
            pending = asyncio.create_task(client.subscribe('suback/test', {'qos': 1}))
            await asyncio.sleep(0)
            assert await asyncio.to_thread(subscribed.wait, 3)
            ticks = 0

            async def ticker():
                nonlocal ticks
                for _ in range(5):
                    await asyncio.sleep(0.01)
                    ticks += 1

            await asyncio.wait_for(ticker(), timeout=2)
            assert ticks == 5
            assert not pending.done(), 'subscribe completed before SUBACK'
            release_ack.set()
            await asyncio.wait_for(pending, timeout=3)
        finally:
            await client.disconnect()


@pytest.mark.asyncio
async def test_events_next_cancellation_and_timeout_do_not_lose_messages(broker: None) -> None:
    """Cancelling or timing out a pending next() keeps queued deliveries."""
    client = pyrs_mqtt.AsyncClient()
    await client.connect(BROKER_URI, 'async-cancel-next')
    events = client.events()
    try:
        await client.subscribe('pytest/cancel-next/+', {'qos': 1})
        pending = asyncio.create_task(events.next())
        await asyncio.sleep(0.05)
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending

        assert await client.publish('pytest/cancel-next/one', b'one', qos=1) == 0
        first = await asyncio.wait_for(events.next(), timeout=5.0)
        assert first is not None and first.topic == 'pytest/cancel-next/one'

        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(events.next(), timeout=0.05)
        assert await client.publish('pytest/cancel-next/two', b'two', qos=1) == 0
        second = await asyncio.wait_for(events.next(), timeout=5.0)
        assert second is not None and second.topic == 'pytest/cancel-next/two'
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_anext_and_async_for_cancellation_do_not_lose_messages(broker: None) -> None:
    """Timed-out or cancelled __anext__/async-for waits preserve queued deliveries."""
    client = pyrs_mqtt.AsyncClient()
    await client.connect(BROKER_URI, 'async-cancel-anext')
    events = client.events()
    try:
        await client.subscribe('pytest/anext-cancel/+', {'qos': 1})

        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(events.__anext__(), timeout=0.05)
        assert await client.publish('pytest/anext-cancel/one', b'one', qos=1) == 0
        first = await asyncio.wait_for(events.__anext__(), timeout=5.0)
        assert first.topic == 'pytest/anext-cancel/one'

        async def next_iteration():
            return await events.__anext__()

        pending = asyncio.create_task(next_iteration())
        await asyncio.sleep(0.05)
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        assert await client.publish('pytest/anext-cancel/two', b'two', qos=1) == 0
        second = await asyncio.wait_for(events.__anext__(), timeout=5.0)
        assert second.topic == 'pytest/anext-cancel/two'

        async def drain_one():
            async for message in events:
                return message

        waiting = asyncio.create_task(drain_one())
        await asyncio.sleep(0.05)
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
        assert await client.publish('pytest/anext-cancel/three', b'three', qos=1) == 0
        third = await asyncio.wait_for(events.__anext__(), timeout=5.0)
        assert third.topic == 'pytest/anext-cancel/three'
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_concurrent_events_next_calls_serialize_without_duplicates(broker: None) -> None:
    """Two waiting next() coroutines consume distinct queued messages."""
    client = pyrs_mqtt.AsyncClient()
    await client.connect(BROKER_URI, 'async-concurrent-next')
    events = client.events()
    try:
        await client.subscribe('pytest/concurrent-next/#', {'qos': 1})
        waiters = [asyncio.create_task(events.next()) for _ in range(2)]
        await asyncio.sleep(0)
        await client.publish('pytest/concurrent-next/1', b'1', qos=1)
        await client.publish('pytest/concurrent-next/2', b'2', qos=1)
        received = await asyncio.wait_for(asyncio.gather(*waiters), timeout=5.0)
        topics = [message.topic for message in received]
        assert sorted(topics) == ['pytest/concurrent-next/1', 'pytest/concurrent-next/2']
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_disconnect_marker_and_async_iteration_end() -> None:
    """Background disconnect yields an empty Message and disconnect ends iteration."""
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        uri = f'mqtt://127.0.0.1:{listener.getsockname()[1]}'
        errors: list[Exception] = []

        def serve() -> None:
            try:
                conn, _ = listener.accept()
                with conn:
                    conn.settimeout(3)
                    assert recv_packet(conn)[0] == 0x10
                    conn.sendall(b'\x20\x03\x00\x00\x00')
                    time.sleep(0.1)
            except Exception as error:
                errors.append(error)

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        client = pyrs_mqtt.AsyncClient()
        client.set_protocol_version('5')
        client.set_connect_timeout(3)
        await client.connect(uri, 'async-disconnect-marker')
        events = client.events()
        try:
            marker = await asyncio.wait_for(events.next(), timeout=5.0)
            assert marker is not None
            assert marker.topic == ''
            assert bytes(marker.payload) == b''

            async def drain():
                count = 0
                async for message in events:
                    assert message.topic == ''
                    count += 1
                return count

            await client.disconnect()
            await asyncio.wait_for(drain(), timeout=5.0)
        finally:
            await client.disconnect()
            thread.join(timeout=4)
        assert not thread.is_alive()
        assert not errors, errors


@pytest.mark.asyncio
async def test_disconnect_before_connect_and_duplicate_connect_errors(broker: None) -> None:
    """Unit-returning coroutines resolve to None; duplicate connect stays localized."""
    client = pyrs_mqtt.AsyncClient(language='zh-CN')
    assert await client.disconnect() is None
    await client.connect(BROKER_URI, 'async-lifecycle')
    with pytest.raises(RuntimeError, match='连接'):
        await client.connect(BROKER_URI, 'async-lifecycle-duplicate')
    assert await client.disconnect() is None
    assert await client.disconnect() is None
    await client.connect(BROKER_URI, 'async-lifecycle-reconnect')
    assert await client.disconnect() is None


@pytest.mark.asyncio
async def test_cancelled_connect_and_disconnect_leave_client_reusable(broker: None) -> None:
    """Cancelling lifecycle awaits never wedges the client or leaks connection state."""
    client = pyrs_mqtt.AsyncClient()
    task = asyncio.create_task(client.connect(BROKER_URI, 'async-cancel-connect-a'))
    await asyncio.sleep(0)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    assert await client.disconnect() is None
    await client.connect(BROKER_URI, 'async-cancel-connect-b')
    assert await client.publish('pytest/after-cancel-connect', b'ok', qos=0) == 0

    disconnect = asyncio.create_task(client.disconnect())
    await asyncio.sleep(0)
    disconnect.cancel()
    try:
        assert await disconnect is None
    except asyncio.CancelledError:
        pass
    assert await asyncio.wait_for(client.disconnect(), timeout=5.0) is None
    await client.connect(BROKER_URI, 'async-cancel-connect-c')
    assert await client.disconnect() is None


@pytest.mark.asyncio
async def test_wait_for_cancelled_subscribe_leaves_connection_usable(broker: None) -> None:
    """A cancelled subscribe wait does not wedge later commands."""
    client = pyrs_mqtt.AsyncClient()
    await client.connect(BROKER_URI, 'async-cancel-subscribe')
    try:
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(client.subscribe('pytest/cancel-subscribe/+', {'qos': 1}), timeout=0)
        assert await client.publish('pytest/cancel-subscribe/after', b'ok', qos=0) == 0
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_sync_client_remains_blocking_surface(broker: None) -> None:
    """The synchronous Client API is not replaced by awaitables."""
    client = pyrs_mqtt.Client(BROKER_URI, client_id='async-regression-sync')
    connected = threading.Event()
    client.set_on_connect(connected.set)
    client.connect()
    try:
        assert connected.wait(5)
        assert client.publish('pytest/sync-regression', b'ok', qos=0) == 0
        assert client.disconnect() is None
    finally:
        client.disconnect()
