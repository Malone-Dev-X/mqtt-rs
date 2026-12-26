"""A new Python client must resume the same on-disk MQTT exchange."""

import socket
import threading

import pyrs_mqtt
import pytest

from async_support import run_call
from control_peer import recv_packet


def connect(kind, uri, path, client_id='persist'):
    options = dict(persistence_path=path, clean_start=False)
    if kind == 'sync':
        client = pyrs_mqtt.Client(uri, client_id, **options)
        client.connect()
    else:
        client = pyrs_mqtt.AsyncClient(**options)
        run_call(client.connect, uri, client_id)
    return client


@pytest.mark.parametrize('kind', ['sync', 'async'])
def test_restart_with_outstanding_publish_and_ack_cleanup(kind, tmp_path):
    path = tmp_path / 'state.dat'
    with socket.create_server(('127.0.0.1', 0)) as listener:
        listener.settimeout(3)
        uri = f'mqtt://127.0.0.1:{listener.getsockname()[1]}'
        for step in range(3):
            client = connect(kind, uri, path)
            try:
                with listener.accept()[0] as peer:
                    peer.settimeout(3)
                    header, body = recv_packet(peer)
                    assert header == 0x10 and not body[7] & 2
                    peer.sendall(b'\x20\x02' + bytes([int(step > 0), 0]))
                    if step == 0:
                        assert run_call(client.publish, 'a', b'data', 1) == 0
                        header, original = recv_packet(peer)
                        assert header == 0x32 and original.endswith(b'data')
                    elif step == 1:
                        done = threading.Event()
                        client.set_on_publish(lambda message: done.set())
                        assert recv_packet(peer) == (0x3A, original)
                        peer.sendall(b'\x40\x02' + original[3:5])
                        assert done.wait(3)
                    else:
                        run_call(client.publish, 'b', b'marker', 0)
                        assert recv_packet(peer) == (0x30, b'\x00\x01bmarker')
            finally:
                run_call(client.disconnect)


@pytest.mark.parametrize('kind', ['sync', 'async'])
def test_bad_store_fails_initialization_without_overwrite(kind, tmp_path):
    path = tmp_path / 'state.dat'
    path.write_bytes(b'corrupted')
    with pytest.raises((RuntimeError, ConnectionError)):
        connect(kind, 'mqtt://127.0.0.1:18830', path)
    assert path.read_bytes() == b'corrupted'
