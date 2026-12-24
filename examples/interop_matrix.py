"""Run local MQTT interoperability checks with Mosquitto and Paho 2.x on Linux."""

import socket
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from queue import Empty, Queue

import paho.mqtt.client as mqtt

HOST = '127.0.0.1'
CERTS = Path(__file__).resolve().parents[1] / 'crates/mqtt-py/tests/certs'


@contextmanager
def broker(binary, scheme):
    with socket.socket() as probe:
        probe.bind((HOST, 0))
        port = probe.getsockname()[1]
    uri = f'{scheme}://{HOST}:{port}'
    if binary:
        command = [binary, 'broker', '--listen', uri]
        if scheme in ('mqtts', 'wss'):
            command.extend(['--tls-cert', CERTS / 'server.crt', '--tls-key', CERTS / 'server.key'])
    else:
        command = ['mosquitto', '-p', str(port)]
    with listener(command, port):
        yield uri, port


@contextmanager
def listener(command, port):
    with subprocess.Popen(command) as process:
        try:
            deadline = time.monotonic() + 5
            while process.poll() is None and time.monotonic() < deadline:
                try:
                    with socket.create_connection((HOST, port), timeout=1):
                        break
                except OSError:
                    time.sleep(0.05)
            else:
                raise RuntimeError(f'broker failed to start on port {port}')
            yield
        finally:
            process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()


def retained(binary, uri, port, external):
    for version, level in [('3.1', '31'), ('3.1.1', '311'), ('5.0', '5')]:
        for qos in ('0', '1', '2'):
            topic = f'interop/{level}/{qos}'
            common = ['-h', HOST, '-p', str(port), '-V', level, '-q', qos, '-t', topic]
            if external:
                publish = [
                    binary,
                    'pub',
                    '-u',
                    uri,
                    '--protocol-version',
                    version,
                    '--qos',
                    qos,
                    '--retain',
                    topic,
                    'kept',
                ]
                if qos == '1':
                    publish.append('--wait')
            else:
                publish = ['mosquitto_pub', *common, '-r', '-m', 'kept']
            subprocess.run(publish, check=True, timeout=35)
            # Subscribe only after the publishing process has exited.
            output = subprocess.check_output(
                ['mosquitto_sub', *common, '-C', '1', '-W', '5', '-F', '%t %q %r %p'], text=True, timeout=8
            )
            if output != f'{topic} {qos} 1 kept\n':
                raise AssertionError(output)
            if external:
                output = subprocess.check_output(
                    [binary, 'sub', '-u', uri, '--qos', qos, '--count', '1', topic], text=True, timeout=8
                )
                if output != f'{topic} kept [qos:{qos} retain]\n':
                    raise AssertionError(output)
            print('PASS retained', uri, version, qos, flush=True)


@contextmanager
def peer(port, scheme, client_id, *, persistent=False, will=False, manual=False, protocol=None):
    if protocol is None:
        protocol = mqtt.MQTTv311 if persistent else mqtt.MQTTv5
    persistent_v5 = persistent and protocol == mqtt.MQTTv5
    events = Queue()
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=client_id,
        protocol=protocol,
        clean_session=False if persistent and not persistent_v5 else None,
        transport='websockets' if scheme in ('ws', 'wss') else 'tcp',
        reconnect_on_failure=False,
        manual_ack=manual,
    )
    if scheme in ('mqtts', 'wss'):
        client.tls_set(ca_certs=str(CERTS / 'ca.crt'))
    if will:
        client.will_set('interop/will', b'gone', qos=1)
    client.on_connect = lambda c, u, flags, rc, props: events.put((rc, flags.session_present))
    client.on_subscribe = lambda c, u, mid, codes, props: events.put(codes)
    client.on_message = lambda c, u, msg: events.put(msg)
    props = mqtt.Properties(mqtt.PacketTypes.CONNECT) if manual or persistent_v5 else None
    if manual:
        props.ReceiveMaximum = 1
    if persistent_v5:
        props.SessionExpiryInterval = 60
        client.connect(HOST, port, clean_start=False, properties=props)
    else:
        client.connect(HOST, port, properties=props)
    client.loop_start()
    try:
        code, resumed = events.get(timeout=5)
        if code != 0:
            raise AssertionError(code)
        yield client, events, resumed
    finally:
        client.disconnect()
        client.loop_stop()


def subscribe(client, events):
    client.subscribe('interop/+', qos=2)
    codes = events.get(timeout=5)
    if codes != [2]:
        raise AssertionError(codes)


def roundtrip(port, scheme):
    with peer(port, scheme, 'transport') as (client, events, _):
        subscribe(client, events)
        props = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
        props.UserProperty = [('zone', '北'), ('zone', '南')]
        sent = client.publish('interop/data', b'\x00\xff', qos=2, properties=props)
        sent.wait_for_publish(timeout=5)
        msg = events.get(timeout=5)
        if not sent.is_published() or (msg.topic, msg.qos, msg.payload, msg.properties.UserProperty) != (
            'interop/data',
            2,
            b'\x00\xff',
            props.UserProperty,
        ):
            raise AssertionError(scheme)
        print('PASS Paho MQTT 5 QoS 2', scheme, flush=True)


def receive_window(port):
    with peer(port, 'mqtt', 'window', manual=True) as (client, events, _):
        subscribe(client, events)
        for payload in (b'first', b'second'):
            sent = client.publish('interop/window', payload, qos=1)
            sent.wait_for_publish(timeout=5)
            if not sent.is_published():
                raise AssertionError('missing publisher PUBACK')
        first = events.get(timeout=5)
        try:
            events.get(timeout=0.5)
        except Empty:
            pass
        else:
            raise AssertionError('second delivery before first PUBACK')
        client.ack(first.mid, first.qos)
        second = events.get(timeout=5)
        if (first.payload, second.payload, first.qos, second.qos) != (b'first', b'second', 1, 1):
            raise AssertionError('incorrect delivery order or QoS')
        client.ack(second.mid, second.qos)
        print('PASS Receive Maximum 1', flush=True)


def recovery(port):
    with peer(port, 'mqtt', 'durable', persistent=True) as (client, events, resumed):
        if resumed:
            raise AssertionError('unexpected existing session')
        subscribe(client, events)
    with peer(port, 'mqtt', 'writer') as (client, _, _):
        sent = client.publish('interop/offline', b'queued', qos=2)
        sent.wait_for_publish(timeout=5)
        if not sent.is_published():
            raise AssertionError('offline publication timed out')
    with peer(port, 'mqtt', 'durable', persistent=True) as (_, events, resumed):
        msg = events.get(timeout=5)
        if not resumed or (msg.topic, msg.payload, msg.qos) != ('interop/offline', b'queued', 2):
            raise AssertionError('session replay failed')
        print('PASS persistent session', flush=True)
        with peer(port, 'mqtt', 'will', will=True) as (writer, _, _):
            writer.socket().shutdown(socket.SHUT_RDWR)
            msg = events.get(timeout=5)
            if (msg.topic, msg.payload, msg.qos) != ('interop/will', b'gone', 1):
                raise AssertionError('will delivery failed')
            print('PASS will', flush=True)


if __name__ == '__main__':
    binary = sys.argv[1]
    with broker(None, 'mqtt') as (uri, port):
        retained(binary, uri, port, True)
        rejected = subprocess.run(
            [binary, 'pub', '-u', uri, '--protocol-version', '5.0', '--qos', '2', '$SYS/interop/test', 'denied'],
            check=False,
            capture_output=True,
            timeout=8,
        )
        if rejected.returncode != 4 or b'0x87' not in rejected.stderr or rejected.stdout:
            raise AssertionError(rejected)
        print('PASS MQTT 5 QoS 2 rejection 0x87', flush=True)
    for scheme in ('mqtt', 'mqtts', 'ws', 'wss'):
        with broker(binary, scheme) as (uri, port):
            if scheme == 'mqtt':
                retained(binary, uri, port, False)
                recovery(port)
                receive_window(port)
            roundtrip(port, scheme)
