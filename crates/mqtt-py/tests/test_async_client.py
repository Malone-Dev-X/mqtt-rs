"""AsyncClient functionality with MQTT 5."""

from __future__ import annotations

import asyncio

import pyrs_mqtt
import pytest


@pytest.mark.asyncio
async def test_connect_sub_pub_next_disconnect(async_client: pyrs_mqtt.AsyncClient) -> None:
    """connect / subscribe / publish / events.next / disconnect（V5.0）。"""
    events = async_client.events()
    async_client.subscribe('pytest/async/+', {'qos': 1})
    async_client.publish('pytest/async/1', b'async-hello', qos=1)
    got = await asyncio.wait_for(asyncio.to_thread(events.next), timeout=5.0)
    assert got is not None
    assert got.topic == 'pytest/async/1'
    assert got.payload == b'async-hello'
