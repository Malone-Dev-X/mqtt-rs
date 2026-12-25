"""CONNACK capabilities reject commands locally without closing either facade."""

from __future__ import annotations

import socket
import threading
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Generator

import pyrs_mqtt
import pytest
from async_support import resolve
from control_peer import recv_packet


@contextmanager
def capability_peer(properties: bytes, identifier: int | None = None) -> Generator[str, None, None]:
    stop = threading.Event()
    errors: list[Exception] = []
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        listener.settimeout(3)
        host, port = listener.getsockname()

        def serve() -> None:
            try:
                conn, _ = listener.accept()
                with conn:
                    conn.settimeout(3)
                    header, _ = recv_packet(conn)
                    assert header == 0x10
                    body = b'\x00\x00' + bytes([len(properties)]) + properties
                    conn.sendall(bytes([0x20, len(body)]) + body)
                    # Rejected commands must not write packets or reserve identifiers.
                    header, body = recv_packet(conn)
                    assert header == 0x82
                    assert body[:2] == b'\x00\x01'
                    props = b'\x00' if identifier is None else bytes([2, 0x0B, identifier])
                    topic = b'capabilities/exact'
                    assert body[2:] == props + len(topic).to_bytes(2, 'big') + topic + b'\x02'
                    conn.sendall(b'\x90\x04' + body[:2] + b'\x00\x02')
                    header, body = recv_packet(conn)
                    assert header == 0x30
                    assert body == len(topic).to_bytes(2, 'big') + topic + b'\x00data'
                    stop.wait(3)
            except (OSError, EOFError, AssertionError, ValueError) as error:
                errors.append(error)

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        try:
            yield f'mqtt://{host}:{port}'
        finally:
            stop.set()
            thread.join(timeout=4)
            assert not thread.is_alive(), 'capability peer did not stop'
            if errors:
                raise errors[0]


async def connect(kind: str, uri: str, language: str):
    client = (
        pyrs_mqtt.Client(uri, client_id='capabilities-sync', language=language)
        if kind == 'sync'
        else pyrs_mqtt.AsyncClient(language=language)
    )
    client.set_protocol_version('5')
    client.set_connect_timeout(3)
    ready = threading.Event()
    client.set_on_connect(ready.set)
    await resolve(client.connect() if kind == 'sync' else client.connect(uri, 'capabilities-async'))
    assert ready.wait(3), 'client did not receive CONNACK'
    return client


def subscription_options(form, identifier):
    options = {
        'qos': 2,
        'no_local': False,
        'retain_as_published': False,
        'retain_handling': 0,
        'subscription_id': identifier,
    }
    return options if form == 'dict' else SimpleNamespace(**options)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('language', ['en', 'zh-CN'])
@pytest.mark.parametrize(
    ('property_id', 'reason'),
    [
        (0x24, 'QoSNotSupported'),
        (0x25, 'RetainNotSupported'),
        (0x28, 'WildcardSubscriptionsNotSupported'),
        (0x29, 'SubscriptionIdsNotSupported'),
        (0x2A, 'SharedSubscriptionsNotSupported'),
    ],
)
async def test_unavailable_feature_fails_locally_and_preserves_connection(
    kind, language, property_id, reason
):
    with capability_peer(bytes([property_id, 0])) as uri:
        client = await connect(kind, uri, language)
        subscribed = []
        client.set_on_subscribe(lambda *args: subscribed.append(args))

        async def reject():
            if property_id == 0x24:
                await resolve(client.publish('capabilities/forbidden', b'data', qos=1))
            elif property_id == 0x25:
                await resolve(client.publish('capabilities/forbidden', b'', retain=True))
            else:
                topic = {
                    0x28: 'capabilities/+',
                    0x29: 'capabilities/exact',
                    0x2A: '$share/group/capabilities/exact',
                }[property_id]
                options = {'qos': 1, 'subscription_id': 7} if property_id == 0x29 else {'qos': 1}
                await resolve(client.subscribe(topic, options))

        try:
            with pytest.raises(RuntimeError, match=reason) as error:
                await reject()
            assert any('\u4e00' <= ch <= '\u9fff' for ch in str(error.value)) == (language == 'zh-CN')
            assert subscribed == []
            # Maximum QoS limits PUBLISH only; the SUBSCRIBE still requests QoS 2.
            await resolve(client.subscribe('capabilities/exact', {'qos': 2}))
            assert await resolve(client.publish('capabilities/exact', b'data')) == 0
        finally:
            await resolve(client.disconnect())


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('form', ['dict', 'attributes'])
async def test_supported_subscription_identifier_is_written(kind, form):
    properties = bytes([0x24, 1, 0x25, 1, 0x28, 1, 0x29, 1, 0x2A, 1])
    with capability_peer(properties, identifier=7) as uri:
        client = await connect(kind, uri, 'en')
        try:
            await resolve(client.subscribe('capabilities/exact', subscription_options(form, 7)))
            assert await resolve(client.publish('capabilities/exact', b'data')) == 0
        finally:
            await resolve(client.disconnect())


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('form', ['dict', 'attributes'])
@pytest.mark.parametrize(
    ('identifier', 'error_type'),
    [
        (-1, OverflowError),
        (2**32, OverflowError),
        ('seven', TypeError),
        (0, RuntimeError),
        (268_435_456, RuntimeError),
        (2**32 - 1, RuntimeError),
    ],
)
async def test_invalid_identifier_is_rejected_without_losing_connection(
    kind, form, identifier, error_type
):
    with capability_peer(b'\x29\x00') as uri:
        client = await connect(kind, uri, 'en')
        try:
            rejected = False
            try:
                await resolve(client.subscribe('capabilities/exact', subscription_options(form, identifier)))
            except error_type:
                rejected = True
                await resolve(client.subscribe('capabilities/exact', {'qos': 2}))
            # Complete the accepted exchange even if invalid input was silently stripped.
            assert await resolve(client.publish('capabilities/exact', b'data')) == 0
            assert rejected, f'invalid subscription identifier {identifier!r} was accepted'
        finally:
            await resolve(client.disconnect())


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('form', ['dict', 'attributes'])
async def test_none_subscription_identifier_is_absent(kind, form):
    with capability_peer(b'\x29\x00') as uri:
        client = await connect(kind, uri, 'en')
        try:
            await resolve(client.subscribe('capabilities/exact', subscription_options(form, None)))
            assert await resolve(client.publish('capabilities/exact', b'data')) == 0
        finally:
            await resolve(client.disconnect())
