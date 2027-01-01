"""Exercise independent Rust and Paho clients using the local interoperability fixtures."""

import socket
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from queue import Empty
from tempfile import TemporaryDirectory

import paho.mqtt.client as mqtt
from paho.mqtt.subscribeoptions import SubscribeOptions
from interop_matrix import CERTS, HOST, broker, listener, peer, receive_window


def free_port():
    with socket.socket() as probe:
        probe.bind((HOST, 0))
        return probe.getsockname()[1]


@contextmanager
def mosquitto(scheme):
    port = free_port()
    with TemporaryDirectory() as directory:
        lines = ['allow_anonymous true']
        if scheme in ('ws', 'wss'):
            # Mosquitto 2.0 also needs a native MQTT listener for its event loop.
            lines.append(f'listener {free_port()} {HOST}')
        lines.append(f'listener {port} {HOST}')
        if scheme in ('ws', 'wss'):
            lines.append('protocol websockets')
        if scheme in ('mqtts', 'wss'):
            lines.append(f'certfile {CERTS / "server.crt"}')
            lines.append(f'keyfile {CERTS / "server.key"}')
        # Use a visible file path: NamedTemporaryFile can be unlinked/unnamed
        # depending on platform tempfile behavior, which a child process cannot open.
        config = Path(directory) / 'mosquitto.conf'
        config.write_text('\n'.join(lines) + '\n')
        with listener(['mosquitto', '-c', str(config)], port):
            yield f'{scheme}://{HOST}:{port}', port


def exchange(executable, uri, port, scheme, version, protocol):
    command = [executable, uri, version]
    if scheme in ('mqtts', 'wss'):
        command.append(CERTS / 'ca.crt')
    with peer(port, scheme, 'paho-live', protocol=protocol) as (client, events, _):
        client.subscribe('live/request', qos=2)
        if events.get(timeout=5) != [2]:
            raise AssertionError('request subscription denied')
        with subprocess.Popen(command) as rust:
            try:
                for qos in range(3):
                    msg = events.get(timeout=5)
                    if (msg.topic, msg.qos, msg.retain, msg.payload) != (
                        'live/request',
                        qos,
                        False,
                        bytes([qos, 0, 255]),
                    ):
                        raise AssertionError((msg.topic, msg.qos, msg.retain, msg.payload))
                    props = None
                    if protocol == mqtt.MQTTv5:
                        props = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
                        props.ContentType = 'application/octet-stream'
                        props.CorrelationData = b'\x00\xff'
                        props.UserProperty = [('zone', '北'), ('zone', '南')]
                        for name in ('ContentType', 'CorrelationData', 'UserProperty'):
                            if getattr(msg.properties, name) != getattr(props, name):
                                raise AssertionError(name)
                    sent = client.publish('live/reply', bytes([255, 0, qos]), qos=qos, properties=props)
                    sent.wait_for_publish(timeout=5)
                    if not sent.is_published():
                        raise AssertionError('reply not acknowledged')
                if rust.wait(timeout=5) != 0:
                    raise AssertionError('Rust peer failed')
            finally:
                if rust.poll() is None:
                    rust.kill()


def subscribe(client, events, topic):
    client.subscribe(topic, qos=2)
    if events.get(timeout=5) != [2]:
        raise AssertionError(f'subscription denied for {topic}')


def publish(client, topic, payload, *, retain=False):
    sent = client.publish(topic, payload, qos=2, retain=retain)
    sent.wait_for_publish(timeout=5)
    if not sent.is_published():
        raise AssertionError(f'missing PUBCOMP for {topic}')


def session_recovery(port, protocol=mqtt.MQTTv311):
    client_id = f'offline{int(protocol)}'
    topic = f'live/{client_id}'
    with peer(port, 'mqtt', 'observer', protocol=protocol) as (writer, notices, _):
        subscribe(writer, notices, 'interop/will')
        with peer(port, 'mqtt', client_id, persistent=True, will=True, protocol=protocol) as (reader, events, resumed):
            if resumed:
                raise AssertionError('unexpected session')
            subscribe(reader, events, topic)
            reader.socket().shutdown(socket.SHUT_RDWR)
            # The Will proves that the broker noticed the lost connection.
            will = notices.get(timeout=5)
            if (will.topic, will.payload, will.qos) != ('interop/will', b'gone', 1):
                raise AssertionError('incorrect Will')
        publish(writer, topic, b'queued')
        with peer(port, 'mqtt', client_id, persistent=True, protocol=protocol) as (_, events, resumed):
            # MQTT 3.1 has no Session Present flag. Replay without SUBSCRIBE proves recovery.
            if protocol != mqtt.MQTTv31 and not resumed:
                raise AssertionError('Session Present was false')
            msg = events.get(timeout=5)
            if (msg.topic, msg.payload, msg.qos, msg.retain) != (topic, b'queued', 2, False):
                raise AssertionError('offline replay failed')


def clear_retained(port):
    with peer(port, 'mqtt', 'writer') as (writer, _, _):
        publish(writer, 'live/retained', b'original', retain=True)
        with peer(port, 'mqtt', 'before') as (reader, events, _):
            subscribe(reader, events, 'live/retained')
            msg = events.get(timeout=5)
            if (msg.payload, msg.retain, msg.qos) != (b'original', True, 2):
                raise AssertionError('missing retained publication')
        publish(writer, 'live/retained', b'', retain=True)
        with peer(port, 'mqtt', 'after') as (reader, events, _):
            subscribe(reader, events, 'live/retained')
            publish(writer, 'live/retained', b'live')
            msg = events.get(timeout=5)
            if (msg.payload, msg.retain, msg.qos) != (b'live', False, 2):
                raise AssertionError('stale retained publication')


def expect_suback(events):
    item = events.get(timeout=5)
    if not isinstance(item, list):
        raise AssertionError(f'expected SUBACK, received {item!r}')
    return item


def mqtt5_features(port):
    # No Local: own publication is suppressed, peer publication delivered.
    with peer(port, 'mqtt', 'nolocal', protocol=mqtt.MQTTv5) as (client, events, _):
        client.subscribe('live/nolocal', options=SubscribeOptions(qos=1, noLocal=True))
        if expect_suback(events) != [1]:
            raise AssertionError('No Local subscription denied')
        sent = client.publish('live/nolocal', b'self', qos=1)
        sent.wait_for_publish(timeout=5)
        try:
            item = events.get(timeout=0.4)
            raise AssertionError(f'No Local delivered own publication: {item!r}')
        except Empty:
            pass
        with peer(port, 'mqtt', 'writer', protocol=mqtt.MQTTv5) as (writer, _, _):
            publish(writer, 'live/nolocal', b'other')
        message = events.get(timeout=5)
        if (message.payload, message.topic) != (b'other', 'live/nolocal'):
            raise AssertionError(message)

    # Retain As Published and Subscription Identifier on a live delivery.
    with peer(port, 'mqtt', 'rap', protocol=mqtt.MQTTv5) as (client, events, _):
        props = mqtt.Properties(mqtt.PacketTypes.SUBSCRIBE)
        props.SubscriptionIdentifier = [42]
        client.subscribe('live/rap', options=SubscribeOptions(qos=1, retainAsPublished=True), properties=props)
        if expect_suback(events) != [1]:
            raise AssertionError('RAP subscription denied')
        with peer(port, 'mqtt', 'writer', protocol=mqtt.MQTTv5) as (writer, _, _):
            publish(writer, 'live/rap', b'r', retain=True)
        message = events.get(timeout=5)
        if not message.retain or getattr(message.properties, 'SubscriptionIdentifier', None) != [42]:
            raise AssertionError((message.retain, message.properties))

    # Overlapping subscriptions keep per-subscription No Local and RAP options.
    with peer(port, 'mqtt', 'overlap-nl', protocol=mqtt.MQTTv5) as (client, events, _):
        client.subscribe('live/overlap-nl/#', options=SubscribeOptions(qos=1, noLocal=True))
        if expect_suback(events) != [1]:
            raise AssertionError('overlapping No Local subscription denied')
        client.subscribe('live/overlap-nl/+', options=SubscribeOptions(qos=1))
        if expect_suback(events) != [1]:
            raise AssertionError('overlapping allowed subscription denied')
        sent = client.publish('live/overlap-nl/x', b'self', qos=1)
        sent.wait_for_publish(timeout=5)
        message = events.get(timeout=5)
        if message.payload != b'self':
            raise AssertionError(message)
        try:
            item = events.get(timeout=0.4)
            raise AssertionError(f'overlapping No Local delivered unexpected copy: {item!r}')
        except Empty:
            pass

    with peer(port, 'mqtt', 'overlap-rap', protocol=mqtt.MQTTv5) as (client, events, _):
        client.subscribe('live/overlap-rap/#', options=SubscribeOptions(qos=1, retainAsPublished=True))
        if expect_suback(events) != [1]:
            raise AssertionError('RAP overlap subscription denied')
        client.subscribe('live/overlap-rap/+', options=SubscribeOptions(qos=1))
        if expect_suback(events) != [1]:
            raise AssertionError('default overlap subscription denied')
        with peer(port, 'mqtt', 'overlap-rap-writer', protocol=mqtt.MQTTv5) as (writer, _, _):
            publish(writer, 'live/overlap-rap/x', b'value', retain=True)
        messages = [events.get(timeout=5), events.get(timeout=5)]
        if sorted(message.retain for message in messages) != [False, True]:
            raise AssertionError([message.retain for message in messages])

    # Client publications to broker-owned $SYS topics are rejected.
    with peer(port, 'mqtt', 'sys-guard-sub', protocol=mqtt.MQTTv5) as (client, events, _):
        client.subscribe('$SYS/interop/#', qos=1)
        if expect_suback(events) != [1]:
            raise AssertionError('reserved $SYS subscription denied')
        with peer(port, 'mqtt', 'sys-guard-pub', protocol=mqtt.MQTTv5) as (writer, _, _):
            sent = writer.publish('$SYS/interop/spoof', b'forged', qos=1)
            sent.wait_for_publish(timeout=5)
        try:
            item = events.get(timeout=0.4)
            raise AssertionError(f'client $SYS publication delivered: {item!r}')
        except Empty:
            pass

    # Client PUBLISH cannot spoof server-only Subscription Identifier properties.
    with peer(port, 'mqtt', 'subid-prop-sub', protocol=mqtt.MQTTv5) as (subscriber, events, _):
        subscriber.subscribe('live/subid-prop', qos=1)
        if expect_suback(events) != [1]:
            raise AssertionError('subid property subscription denied')
        with peer(port, 'mqtt', 'subid-prop-pub', protocol=mqtt.MQTTv5) as (publisher, _, _):
            props = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
            props.SubscriptionIdentifier = [99]
            sent = publisher.publish('live/subid-prop', b'spoof', qos=0, properties=props)
            sent.wait_for_publish(timeout=5)
        deadline = time.monotonic() + 0.4
        while time.monotonic() < deadline:
            try:
                item = events.get(timeout=0.05)
            except Empty:
                continue
            if isinstance(item, list):
                continue
            if getattr(item.properties, 'SubscriptionIdentifier', None) == [99]:
                raise AssertionError(f'client-supplied Subscription Identifier forwarded: {item!r}')

    # Retain Handling 2 suppresses retained delivery on subscribe.
    with peer(port, 'mqtt', 'rhwriter', protocol=mqtt.MQTTv5) as (writer, _, _):
        publish(writer, 'live/rh', b'ret', retain=True)
    with peer(port, 'mqtt', 'rh2', protocol=mqtt.MQTTv5) as (client, events, _):
        client.subscribe('live/rh', options=SubscribeOptions(qos=1, retainHandling=2))
        if expect_suback(events) != [1]:
            raise AssertionError('Retain Handling subscription denied')
        try:
            item = events.get(timeout=0.4)
            raise AssertionError(f'Retain Handling 2 delivered retained message: {item!r}')
        except Empty:
            pass

    # Shared subscription: each publication reaches exactly one group member.
    with peer(port, 'mqtt', 'share-a', protocol=mqtt.MQTTv5) as (first, first_events, _):
        with peer(port, 'mqtt', 'share-b', protocol=mqtt.MQTTv5) as (second, second_events, _):
            first.subscribe('$share/workers/live/shared', qos=1)
            second.subscribe('$share/workers/live/shared', qos=1)
            if expect_suback(first_events) != [1] or expect_suback(second_events) != [1]:
                raise AssertionError('shared subscription denied')
            with peer(port, 'mqtt', 'writer', protocol=mqtt.MQTTv5) as (writer, _, _):
                for index in range(6):
                    publish(writer, 'live/shared', f'm{index}'.encode())
            received = []
            deadline = time.monotonic() + 5
            while len(received) < 6 and time.monotonic() < deadline:
                for events in (first_events, second_events):
                    try:
                        item = events.get(timeout=0.05)
                        if not isinstance(item, list):
                            received.append(item.payload)
                    except Empty:
                        pass
            if sorted(received) != [f'm{i}'.encode() for i in range(6)]:
                raise AssertionError(received)

    # Shared subscriptions serve live traffic only, not retained messages on subscribe.
    with peer(port, 'mqtt', 'shared-ret-writer', protocol=mqtt.MQTTv5) as (writer, _, _):
        publish(writer, 'live/shared-ret', b'kept', retain=True)
    with peer(port, 'mqtt', 'shared-ret-sub', protocol=mqtt.MQTTv5) as (client, events, _):
        client.subscribe('$share/workers/live/shared-ret', qos=1)
        if expect_suback(events) != [1]:
            raise AssertionError('shared subscription denied')
        try:
            item = events.get(timeout=0.4)
            raise AssertionError(f'shared subscription delivered retained message: {item!r}')
        except Empty:
            pass

    # Retained Message Expiry is decremented on delivery and expires afterward.
    expiry_seconds = 3
    with peer(port, 'mqtt', 'expwriter', protocol=mqtt.MQTTv5) as (writer, _, _):
        props = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
        props.MessageExpiryInterval = expiry_seconds
        sent = writer.publish('live/exp', b'old', qos=1, retain=True, properties=props)
        sent.wait_for_publish(timeout=5)
    with peer(port, 'mqtt', 'exp1', protocol=mqtt.MQTTv5) as (client, events, _):
        client.subscribe('live/exp', qos=1)
        suback = None
        messages = []
        while suback is None or not messages:
            item = events.get(timeout=5)
            if isinstance(item, list):
                suback = item
            else:
                messages.append(item)
        if suback != [1]:
            raise AssertionError(suback)
        if len(messages) != 1 or messages[0].payload != b'old':
            raise AssertionError(messages)
        remaining = getattr(messages[0].properties, 'MessageExpiryInterval', None)
        if remaining not in range(1, expiry_seconds + 1):
            raise AssertionError(f'unexpected remaining expiry: {remaining}')
    time.sleep(expiry_seconds + 0.2)
    with peer(port, 'mqtt', 'exp2', protocol=mqtt.MQTTv5) as (client, events, _):
        client.subscribe('live/exp', qos=1)
        if expect_suback(events) != [1]:
            raise AssertionError('expired retained subscription denied')
        try:
            item = events.get(timeout=0.4)
            raise AssertionError(f'expired retained message delivered: {item!r}')
        except Empty:
            pass


if __name__ == '__main__':
    binary, executable = sys.argv[1:]
    for name in ('mosquitto', 'mqtt-rs'):
        for scheme in ('mqtt', 'mqtts', 'ws', 'wss'):
            with mosquitto(scheme) if name == 'mosquitto' else broker(binary, scheme) as (uri, port):
                if scheme == 'mqtt':
                    clear_retained(port)
                    print('PASS', name, 'retained deletion', flush=True)
                    receive_window(port)
                    mqtt5_features(port)
                    print('PASS', name, 'MQTT 5 options/shared/expiry', flush=True)
                for version, protocol in [('3.1', mqtt.MQTTv31), ('3.1.1', mqtt.MQTTv311), ('5.0', mqtt.MQTTv5)]:
                    if scheme == 'mqtt':
                        session_recovery(port, protocol)
                        print('PASS', name, version, 'Will and offline replay', flush=True)
                    print('Running', name, scheme, version, flush=True)
                    exchange(executable, uri, port, scheme, version, protocol)
                    print('PASS', name, scheme, version, 'QoS 0/1/2', flush=True)
