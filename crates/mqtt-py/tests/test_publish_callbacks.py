"""Publish callbacks report acknowledgment completion and original message data."""

import pytest

from async_support import run_call
from publish_support import ack, complete, connected, no_callback, publication
from control_peer import recv_packet


@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('qos', [1, 2])
def test_publish_callback_waits_for_final_ack(kind, qos):
    with connected(kind) as (client, conn, callbacks, _logs):
        properties = [('trace', 'first'), ('trace', 'second')]
        assert run_call(client.publish_properties, 'complete/original', b'\x00\xffpayload', qos, True, properties) == 0
        packet_id = publication(conn, qos)
        no_callback(callbacks)
        if qos == 2:
            ack(conn, 0x50, packet_id)
            assert recv_packet(conn)[0] == 0x62
            no_callback(callbacks)
        final_kind = 0x40 if qos == 1 else 0x70
        ack(conn, final_kind, packet_id)
        assert callbacks.get(timeout=3) == ('complete/original', b'\x00\xffpayload', qos, True, properties)
        ack(conn, final_kind, packet_id)
        no_callback(callbacks)


@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('stage', ['puback', 'pubrec', 'pubcomp'])
def test_rejected_publish_logs_without_success_callback(kind, stage):
    qos = 1 if stage == 'puback' else 2
    with connected(kind) as (client, conn, callbacks, logs):
        assert run_call(client.publish, 'rejected', b'denied', qos) == 0
        packet_id = publication(conn, qos)
        if stage == 'pubcomp':
            ack(conn, 0x50, packet_id)
            assert recv_packet(conn)[0] == 0x62
        ack(
            conn,
            {'puback': 0x40, 'pubrec': 0x50, 'pubcomp': 0x70}[stage],
            packet_id,
            0x87 if stage != 'pubcomp' else 0x92,
        )
        level, message = logs.get(timeout=3)
        assert level == 'ERROR' and 'rejected' in message.lower()
        no_callback(callbacks)


@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('qos', [1, 2])
def test_reordered_acks_keep_each_original_message(kind, qos):
    with connected(kind) as (client, conn, callbacks, _logs):
        expected = []
        ids = []
        for index in range(3):
            topic, payload = f'order/{index}', bytes([index, 255])
            assert run_call(client.publish, topic, payload, qos, bool(index % 2)) == 0
            ids.append(publication(conn, qos))
            expected.append((topic, payload, qos, bool(index % 2), []))
        no_callback(callbacks)
        for index in [2, 0, 1]:
            complete(conn, qos, ids[index])
            assert callbacks.get(timeout=3) == expected[index]
        no_callback(callbacks)


@pytest.mark.parametrize('kind', ['sync', 'async'])
def test_qos0_callback_follows_successful_write(kind):
    with connected(kind) as (client, conn, callbacks, _logs):
        assert run_call(client.publish, 'qos0', b'written', 0, True) == 0
        publication(conn, 0)
        assert callbacks.get(timeout=3) == ('qos0', b'written', 0, True, [])
        no_callback(callbacks)
