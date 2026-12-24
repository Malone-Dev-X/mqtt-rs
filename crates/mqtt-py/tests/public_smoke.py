"""Shared bidirectional QoS 0/1/2 round trip used by the opt-in public broker tests."""

from __future__ import annotations

import asyncio
import queue
import threading
import uuid

import pyrs_mqtt


async def round_trip(broker_uri: str, protocol: str, client_kind: str) -> None:
    # Version names match the wire protocol: 3.1 = MQIsdp/3, 3.1.1 = MQTT/4, 5.0 = MQTT/5.
    run = uuid.uuid4().hex[:16]
    root = f'mqtt-rs/smoke/{run}'
    received: queue.Queue[pyrs_mqtt.Message] = queue.Queue()
    peer_received: queue.Queue[pyrs_mqtt.Message] = queue.Queue()
    client = pyrs_mqtt.Client(broker_uri, client_id=f'mqr{run}s') if client_kind == 'sync' else pyrs_mqtt.AsyncClient()
    peer = pyrs_mqtt.Client(broker_uri, client_id=f'mqr{run}p')
    peer.set_on_message(peer_received.put)
    if client_kind == 'sync':
        client.set_on_message(received.put)
    # A slow TLS handshake must not consume the SUBACK deadline.
    client_ready = threading.Event()
    peer_ready = threading.Event()
    client.set_on_connect(client_ready.set)
    peer.set_on_connect(peer_ready.set)
    for current in (client, peer):
        current.set_protocol_version(protocol)
        current.set_connect_timeout(30)
    try:
        if client_kind == 'sync':
            client.connect()
        else:
            client.connect(broker_uri, f'mqr{run}a')
            events = client.events()
        peer.connect()
        ready = await asyncio.gather(*(asyncio.to_thread(event.wait, 30) for event in (client_ready, peer_ready)))
        assert all(ready), f'CONNACK timeout for {broker_uri} (client, peer): {ready}'
        client.subscribe(f'{root}/client/#', {'qos': 2})
        peer.subscribe(f'{root}/peer/#', {'qos': 2})
        # Publish from another connection immediately after subscribe returns, without extra waits.
        for qos in (0, 1, 2):
            payload = f'public-smoke-qos-{qos}'.encode()
            topic = f'{root}/client/{qos}'
            assert peer.publish(topic, payload, qos=qos, retain=False) == 0
            if client_kind == 'sync':
                message = await asyncio.to_thread(received.get, True, 8)
            else:
                message = await asyncio.wait_for(asyncio.to_thread(events.next), timeout=8)
            assert message is not None
            assert (message.topic, message.payload, message.qos, message.retain) == (topic, payload, qos, False)
            topic = f'{root}/peer/{qos}'
            assert client.publish(topic, payload, qos=qos, retain=False) == 0
            message = await asyncio.to_thread(peer_received.get, True, 8)
            assert (message.topic, message.payload, message.qos, message.retain) == (topic, payload, qos, False)
        client.unsubscribe(f'{root}/client/#')
        peer.unsubscribe(f'{root}/peer/#')
    finally:
        client.disconnect()
        peer.disconnect()
