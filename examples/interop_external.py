"""Run independent checks on a fresh, disposable loopback MQTT broker."""

import socket
import subprocess
import sys
import traceback
from pathlib import Path
from queue import Empty

import paho.mqtt.client as mqtt
from interop_live import clear_retained, exchange, publish, session_recovery, subscribe
from interop_matrix import HOST, peer, receive_window


def resume_subscription(port):
    # Isolate session restoration from Will delivery and offline queue handling.
    with peer(port, 'mqtt', 'reader', persistent=True) as (client, events, resumed):
        if resumed:
            raise AssertionError('unexpected existing reader session')
        subscribe(client, events, 'test/check')
        client.socket().shutdown(socket.SHUT_RDWR)
    with peer(port, 'mqtt', 'reader', persistent=True) as (_, events, resumed):
        if not resumed:
            raise AssertionError('Session Present was false')
        with peer(port, 'mqtt', 'writer') as (writer, _, _):
            publish(writer, 'test/check', b'after')
        msg = events.get(timeout=5)
        if (msg.topic, msg.payload, msg.qos, msg.retain) != ('test/check', b'after', 2, False):
            raise AssertionError('subscription was not restored')


def verify(port, examples):
    uri = f'mqtt://{HOST}:{port}'
    checks = [
        (version, exchange, (examples / 'interop_peer', uri, port, 'mqtt', version, protocol))
        for version, protocol in [('3.1', mqtt.MQTTv31), ('3.1.1', mqtt.MQTTv311), ('5.0', mqtt.MQTTv5)]
    ]
    checks.extend([
        ('Rust reconnect', reconnect, (examples, port)),
        ('Paho subscription resume', resume_subscription, (port,)),
        ('Paho recovery', session_recovery, (port,)),
        ('retained deletion', clear_retained, (port,)),
        ('Receive Maximum', receive_window, (port,)),
    ])
    failures = 0
    for name, check, args in checks:
        try:
            check(*args)
        except (AssertionError, Empty, OSError, RuntimeError, subprocess.SubprocessError, AttributeError):
            traceback.print_exc()
            print('FAIL', name, flush=True)
            failures += 1
        else:
            print('OK', name, flush=True)
    return failures


def reconnect(examples, port):
    subprocess.run([examples / 'interop_reconnect', str(port)], timeout=50, check=True)


if __name__ == '__main__':
    sys.exit(verify(int(sys.argv[1]), Path(sys.argv[2])))
