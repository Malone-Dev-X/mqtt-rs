"""MQTT 3.1.1 exchanges used by the serial redb acknowledgment probe."""

import socket
import time
from contextlib import contextmanager


def word(value):
    return value.to_bytes(2, 'big')


def field(data):
    return word(len(data)) + data


TOPIC = field(b'bench/persistent')
PAYLOAD_SIZE = 1024


def payload(sequence, qos):
    return word(sequence) + bytes([qos]) * (PAYLOAD_SIZE - 2)


def packet(header, body=b''):
    size = len(body)
    length = bytearray()
    while size >= 128:
        length.append(128 | (size % 128))
        size //= 128
    length.append(size)
    return bytes([header]) + length + body


def exact(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise EOFError(f'connection closed after {len(data)} of {size} bytes')
        data.extend(chunk)
    return bytes(data)


def receive(sock):
    header, size = exact(sock, 2)
    # Only the fixed 1 KiB PUBLISH needs a second length byte in this workload.
    if size >= 128:
        high = exact(sock, 1)[0]
        if not 0 < high < 128:
            raise ValueError('unexpected MQTT remaining length')
        size = (size % 128) + high * 128
    return header, exact(sock, size)


def expect(sock, name, header, body):
    actual, data = receive(sock)
    if (actual, data) != (header, body):
        raise ValueError(f'expected {name} {body.hex()}, received {actual:#04x} {data[:8].hex()}')


@contextmanager
def client(port, name, *, resume=False):
    sock = socket.create_connection(('127.0.0.1', port), timeout=10)
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.sendall(packet(0x10, field(b'MQTT') + bytes([4, 0, 0, 60]) + field(name)))
        expect(sock, 'CONNACK', 0x20, bytes([resume, 0]))
        yield sock
        sock.sendall(packet(0xE0))
        if sock.recv(1):
            raise ValueError('unexpected data after DISCONNECT')
    finally:
        sock.close()


def subscribe(sock, qos):
    request = word(1) + TOPIC + bytes([qos])
    sock.sendall(packet(0x82, request))
    expect(sock, 'SUBACK', 0x90, word(1) + bytes([qos]))


def publish(sock, qos, count):
    samples = []
    for sequence in range(1, count + 1):
        identifier = word(sequence)
        message = packet(0x30 | (qos << 1), TOPIC + identifier + payload(sequence, qos))
        start = time.perf_counter_ns()
        sock.sendall(message)
        if qos == 2:
            expect(sock, 'PUBREC', 0x50, identifier)
            sock.sendall(packet(0x62, identifier))
            expect(sock, 'PUBCOMP', 0x70, identifier)
        else:
            expect(sock, 'PUBACK', 0x40, identifier)
        samples.append(time.perf_counter_ns() - start)
    return samples


def publish_concurrent(sock, qos, count, in_flight):
    """Pipelined acknowledgments: keep up to `in_flight` publications outstanding.

    Returns the total nanoseconds for all `count` publications to complete,
    so the caller can derive sustained rate without assuming serial in-flight.
    """
    window = max(1, min(in_flight, count))
    send_publish = lambda sequence: sock.sendall(
        packet(0x30 | (qos << 1), TOPIC + word(sequence) + payload(sequence, qos))
    )
    start = time.perf_counter_ns()
    next_id = 1
    for sequence in range(next_id, next_id + window):
        send_publish(sequence)
    next_id += window
    if qos == 1:
        completed = 0
        while completed < count:
            header, body = receive(sock)
            if (header, body) != (0x40, word(completed + 1)):
                raise ValueError(f'expected PUBACK {completed + 1}, received {header:#04x} {body[:8].hex()}')
            completed += 1
            if next_id <= count:
                send_publish(next_id)
                next_id += 1
    else:
        next_pubrec = 1
        next_pubcomp = 1
        while next_pubcomp <= count:
            header, body = receive(sock)
            if header == 0x50:
                if body != word(next_pubrec):
                    raise ValueError(f'expected PUBREC {next_pubrec}, received {body[:8].hex()}')
                sock.sendall(packet(0x62, word(next_pubrec)))
                next_pubrec += 1
            elif header == 0x70:
                if body != word(next_pubcomp):
                    raise ValueError(f'expected PUBCOMP {next_pubcomp}, received {body[:8].hex()}')
                next_pubcomp += 1
                if next_id <= count:
                    send_publish(next_id)
                    next_id += 1
            else:
                raise ValueError(f'unexpected packet {header:#04x} in QoS 2 window')
    return time.perf_counter_ns() - start


def replay(sock, qos, count):
    # The broker can start later PUBLISH exchanges before earlier PUBREL packets arrive.
    pending = set()
    received = 0
    while received < count or pending:
        header, body = receive(sock)
        if header == 0x62:
            if body not in pending:
                raise ValueError('unmatched PUBREL')
            pending.remove(body)
            sock.sendall(packet(0x70, body))
            continue
        if header != 0x30 | (qos << 1) or not body.startswith(TOPIC) or received == count:
            raise ValueError(f'unexpected replay packet {header:#04x} after {received} messages')
        identifier = body[len(TOPIC) : len(TOPIC) + 2]
        if len(identifier) != 2 or identifier == word(0) or identifier in pending:
            raise ValueError('invalid replay packet identifier')
        if body[len(TOPIC) + 2 :] != payload(received + 1, qos):
            raise ValueError(f'unexpected payload at position {received + 1}')
        received += 1
        if qos == 2:
            pending.add(identifier)
        sock.sendall(packet(0x50 if qos == 2 else 0x40, identifier))
    sock.sendall(packet(0xC0))
    expect(sock, 'PINGRESP', 0xD0, b'')
    return received
