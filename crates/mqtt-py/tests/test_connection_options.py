"""Connection options preserve the two Python facades' existing contracts."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import socket
import threading

import pytest
import pyrs_mqtt

from async_support import resolve


@pytest.mark.parametrize('value', [None, 7])
def test_sync_optional_properties_remain_read_only(value: int | None) -> None:
    options = dict.fromkeys(['session_expiry_interval', 'receive_maximum', 'max_packet_size', 'topic_alias_max'], value)
    client = pyrs_mqtt.Client('mqtt://localhost', **options)
    for name in options:
        assert getattr(client, name) == value
        with pytest.raises(AttributeError):
            setattr(client, name, 9)


def _connect_frame(listener: socket.socket) -> bytes:
    connection, _ = listener.accept()
    with connection:
        connection.settimeout(5)
        header = connection.recv(1)
        assert header == b'\x10'
        size, multiplier = 0, 1
        while True:
            encoded = connection.recv(1)[0]
            size += (encoded & 127) * multiplier
            if encoded < 128:
                break
            multiplier *= 128
        body = bytearray()
        while len(body) < size:
            chunk = connection.recv(size - len(body))
            assert chunk, 'CONNECT ended before its declared length'
            body.extend(chunk)
        connection.sendall(b'\x20\x03\x00\x00\x00')
        connection.recv(1024)
        return bytes(body)


@pytest.mark.asyncio
@pytest.mark.parametrize('explicit', [False, True])
async def test_facades_send_equivalent_connect_options(explicit: bool) -> None:
    options = (
        dict(
            session_expiry_interval=3600,
            receive_maximum=12,
            max_packet_size=2048,
            topic_alias_max=3,
            username='initial',
            password='initial',
            will=('initial/will', b'initial', 0, False),
        )
        if explicit
        else {}
    )
    frames = []
    with socket.socket() as listener, ThreadPoolExecutor(max_workers=1) as peer:
        listener.bind(('127.0.0.1', 0))
        listener.listen()
        listener.settimeout(5)
        uri = f'mqtt://127.0.0.1:{listener.getsockname()[1]}'
        for sync in (True, False):
            received = peer.submit(_connect_frame, listener)
            client = pyrs_mqtt.Client(uri, client_id='options', **options) if sync else pyrs_mqtt.AsyncClient(**options)
            connected = threading.Event()
            client.set_on_connect(lambda *_: connected.set())
            client.set_protocol_version('5.0')
            if explicit:
                client.username_pw_set('alice', 'secret')
                client.set_will('options/will', b'bye', 1, True)
                client.reconnect_delay_set(10, 100)
            try:
                await resolve(client.connect() if sync else client.connect(uri, 'options'))
                assert connected.wait(5), 'CONNECT was not acknowledged'
            finally:
                await resolve(client.disconnect())
            frames.append(received.result(timeout=5))
    assert frames[0] == frames[1]
