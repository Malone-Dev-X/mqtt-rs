"""Controlled MQTT 5 peer for publication-completion tests."""

from contextlib import contextmanager
from queue import Empty, Queue
import socket
import threading

import pyrs_mqtt
import pytest

from async_support import run_call
from control_peer import recv_packet


def snapshot(message):
    return (message.topic, bytes(message.payload), message.qos, message.retain, message.properties)


def no_callback(callbacks):
    with pytest.raises(Empty):
        callbacks.get(timeout=0.05)


def publication(conn, qos):
    header, body = recv_packet(conn)
    assert (header >> 1) & 3 == qos
    topic_end = 2 + int.from_bytes(body[:2], 'big')
    return body[topic_end : topic_end + 2] if qos else b''


def ack(conn, kind, packet_id, reason=0):
    conn.sendall(bytes([kind, 4]) + packet_id + bytes([reason, 0]))


def complete(conn, qos, packet_id):
    if qos == 1:
        ack(conn, 0x40, packet_id)
    else:
        ack(conn, 0x50, packet_id)
        header, body = recv_packet(conn)
        assert header == 0x62 and body[:2] == packet_id
        ack(conn, 0x70, packet_id)


@contextmanager
def connected(kind):
    callbacks, logs = Queue(), Queue()
    ready = threading.Event()
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        listener.settimeout(3)
        host, port = listener.getsockname()
        uri = f'mqtt://{host}:{port}'
        client = pyrs_mqtt.Client(uri) if kind == 'sync' else pyrs_mqtt.AsyncClient()
        client.set_protocol_version('5.0')
        client.set_on_connect(ready.set)
        client.set_on_publish(lambda message: callbacks.put(snapshot(message)))
        client.set_on_log(lambda level, message: logs.put((level, message)) if level == 'ERROR' else None)
        if kind == 'sync':
            client.connect()
        else:
            run_call(client.connect, uri, 'publication-async')
        conn, _ = listener.accept()
        with conn:
            try:
                conn.settimeout(3)
                assert recv_packet(conn)[0] == 0x10
                conn.sendall(b'\x20\x03\x00\x00\x00')
                assert ready.wait(3)
                yield client, conn, callbacks, logs
            finally:
                if kind == 'sync':
                    client.disconnect()
                else:
                    run_call(client.disconnect)
