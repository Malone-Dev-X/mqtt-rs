"""Connection, publish, subscription, disconnection, and log callbacks.

Both clients expose callback slots and invoke them for the corresponding events.
"""

from __future__ import annotations

import asyncio
import time

import pyrs_mqtt
import pytest

from conftest import BROKER_URI


def _wait_for(predicate, timeout=2.0, interval=0.05):
    """Poll until a predicate is true, allowing background delivery to finish."""
    elapsed = 0.0
    while elapsed < timeout:
        if predicate():
            return True
        time.sleep(interval)
        elapsed += interval
    return False


async def _async_wait_for(predicate, timeout=2.0, interval=0.05):
    """Poll without blocking the asyncio event loop."""
    elapsed = 0.0
    while elapsed < timeout:
        if predicate():
            return True
        await asyncio.sleep(interval)
        elapsed += interval
    return False


# Blocking Client callbacks.


def test_sync_callbacks_exist_and_settable() -> None:
    """Client callback slots accept None and callables."""
    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-cb-exist')
    c.set_on_connect(None)
    c.set_on_publish(None)
    c.set_on_subscribe(None)
    c.set_on_disconnect(None)
    c.set_on_log(None)
    c.set_on_connect(lambda: None)
    c.set_on_publish(lambda m: None)
    c.set_on_subscribe(lambda f, q: None)
    c.set_on_disconnect(lambda: None)
    c.set_on_log(lambda level, msg: None)
    assert c.on_connect is not None
    assert c.on_publish is not None
    assert c.on_subscribe is not None
    assert c.on_disconnect is not None
    assert c.on_log is not None


def test_sync_on_connect_triggered(broker: None) -> None:
    """on_connect fires after connection succeeds."""
    called: list[bool] = []
    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-cb-connect')
    c.set_on_connect(lambda: called.append(True))
    c.connect()
    assert _wait_for(lambda: called), f'on_connect not triggered: {called}'
    c.disconnect()


def test_sync_on_publish_triggered(broker: None) -> None:
    """on_publish receives a Message after publish completes."""
    received: list[pyrs_mqtt.Message] = []
    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-cb-publish', keep_alive=30)
    c.set_on_publish(lambda m: received.append(m))
    c.connect()
    c.publish('pytest/cb/pub/1', b'cb-pub', qos=1)
    assert _wait_for(lambda: len(received) == 1), f'on_publish not triggered: {received}'
    c.disconnect()
    assert received[0].topic == 'pytest/cb/pub/1'
    assert received[0].payload == b'cb-pub'


def test_sync_on_subscribe_triggered(broker: None) -> None:
    """on_subscribe receives the filter and QoS after subscription succeeds."""
    called: list[tuple[str, int]] = []
    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-cb-sub')
    c.set_on_subscribe(lambda f, q: called.append((f, q)))
    c.connect()
    c.subscribe('pytest/cb/sub/+', {'qos': 1})
    assert _wait_for(lambda: called), f'on_subscribe not triggered: {called}'
    assert called == [('pytest/cb/sub/+', 1)]
    c.disconnect()


def test_sync_on_disconnect_triggered(broker: None) -> None:
    """on_disconnect fires after disconnect."""
    called: list[bool] = []
    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-cb-disc')
    c.set_on_disconnect(lambda: called.append(True))
    c.connect()
    c.disconnect()
    assert called == [True], f'on_disconnect not triggered: {called}'


def test_sync_on_log_triggered(broker: None) -> None:
    """on_log receives a level and message for connection changes."""
    messages: list[tuple[str, str]] = []
    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-cb-log')
    c.set_on_log(lambda level, msg: messages.append((level, msg)))
    c.connect()
    # Allow the background loop to process Connected and its log entry.
    time.sleep(0.3)
    c.disconnect()
    assert _wait_for(lambda: len(messages) >= 2), f'on_log not triggered enough: {messages}'
    levels = [m[0] for m in messages]
    assert 'INFO' in levels, f'no INFO log: {messages}'


def test_sync_callback_exception_safe(broker: None) -> None:
    """Python callback exceptions do not escape into the Rust event loop."""
    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-cb-exc')

    def bad_cb(_m: pyrs_mqtt.Message) -> None:
        raise ValueError('callback error')

    c.set_on_publish(bad_cb)
    c.connect()
    c.publish('pytest/cb/exc', b'x', qos=0)  # Must not panic.
    c.disconnect()


# AsyncClient callbacks.


def test_async_callbacks_exist_and_settable() -> None:
    """AsyncClient callback slots can be configured."""
    ac = pyrs_mqtt.AsyncClient()
    ac.set_on_connect(None)
    ac.set_on_publish(None)
    ac.set_on_subscribe(None)
    ac.set_on_disconnect(None)
    ac.set_on_log(None)
    ac.set_on_connect(lambda: None)
    ac.set_on_publish(lambda m: None)
    ac.set_on_subscribe(lambda f, q: None)
    ac.set_on_disconnect(lambda: None)
    ac.set_on_log(lambda level, msg: None)
    assert ac.on_connect is not None
    assert ac.on_publish is not None
    assert ac.on_subscribe is not None
    assert ac.on_disconnect is not None
    assert ac.on_log is not None


@pytest.mark.asyncio
async def test_async_on_connect_triggered(broker: None) -> None:
    """AsyncClient invokes on_connect after connecting."""
    called: list[bool] = []
    ac = pyrs_mqtt.AsyncClient()
    ac.set_on_connect(lambda: called.append(True))
    await ac.connect(BROKER_URI, 'py-cb-async-connect')
    assert await _async_wait_for(lambda: called), f'async on_connect not triggered: {called}'
    await ac.disconnect()


@pytest.mark.asyncio
async def test_async_on_subscribe_triggered(broker: None) -> None:
    """AsyncClient invokes on_subscribe after subscribing."""
    called: list[tuple[str, int]] = []
    ac = pyrs_mqtt.AsyncClient()
    ac.set_on_subscribe(lambda f, q: called.append((f, q)))
    await ac.connect(BROKER_URI, 'py-cb-async-sub')
    await ac.subscribe('pytest/cb/async/sub/+', {'qos': 1})
    assert await _async_wait_for(lambda: called), f'async on_subscribe not triggered: {called}'
    assert called == [('pytest/cb/async/sub/+', 1)]
    await ac.disconnect()


@pytest.mark.asyncio
async def test_async_on_disconnect_triggered(broker: None) -> None:
    """AsyncClient invokes on_disconnect after disconnecting."""
    called: list[bool] = []
    ac = pyrs_mqtt.AsyncClient()
    ac.set_on_disconnect(lambda: called.append(True))
    await ac.connect(BROKER_URI, 'py-cb-async-disc')
    await ac.disconnect()
    assert called == [True], f'async on_disconnect not triggered: {called}'


@pytest.mark.asyncio
async def test_async_on_log_triggered(broker: None) -> None:
    """AsyncClient logs connection changes through on_log."""
    messages: list[tuple[str, str]] = []
    ac = pyrs_mqtt.AsyncClient()
    ac.set_on_log(lambda level, msg: messages.append((level, msg)))
    await ac.connect(BROKER_URI, 'py-cb-async-log')
    await asyncio.sleep(0.3)
    await ac.disconnect()
    assert await _async_wait_for(lambda: len(messages) >= 2), f'async on_log not triggered enough: {messages}'
