"""Incoming messages and callback failures must not complete publications."""

from queue import Queue
import threading

import pytest

from async_support import run_call
from publish_support import complete, connected, no_callback, publication, snapshot


@pytest.mark.parametrize('kind', ['sync', 'async'])
def test_received_message_does_not_invoke_publish_callback(kind):
    with connected(kind) as (client, conn, callbacks, _logs):
        received = threading.Event()
        if kind == 'sync':
            client.set_on_message(lambda _message: received.set())
        # QoS 0 PUBLISH may arrive independently of any application publication.
        body = b'\x00\x08incoming\x00from-peer'
        conn.sendall(bytes([0x30, len(body)]) + body)
        if kind == 'sync':
            assert received.wait(3)
        else:
            # The async event stream is tested separately by its existing suite;
            # a completed publication supplies an ordering barrier here.
            assert run_call(client.publish, 'barrier', b'outbound', 1) == 0
            packet_id = publication(conn, 1)
            complete(conn, 1, packet_id)
            assert callbacks.get(timeout=3) == ('barrier', b'outbound', 1, False, [])
        no_callback(callbacks)


@pytest.mark.parametrize('kind', ['sync', 'async'])
def test_publish_callback_exception_does_not_stop_later_commands(kind):
    observed = Queue()

    def callback(message):
        observed.put(snapshot(message))
        raise ValueError('intentional callback failure')

    with connected(kind) as (client, conn, _callbacks, _logs):
        client.set_on_publish(callback)
        for index in range(2):
            assert run_call(client.publish, f'exception/{index}', b'completed', 1) == 0
            packet_id = publication(conn, 1)
            no_callback(observed)
            complete(conn, 1, packet_id)
            assert observed.get(timeout=3) == (f'exception/{index}', b'completed', 1, False, [])
