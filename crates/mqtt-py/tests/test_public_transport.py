"""Opt-in public TLS and WebSocket interoperability tests (MQTT_PUBLIC_TESTS=1)."""

from __future__ import annotations

import os

import pytest
from public_smoke import round_trip

PUBLIC_TRANSPORTS = tuple(
    uri.strip()
    for uri in os.environ.get(
        'MQTT_PUBLIC_TRANSPORTS',
        'mqtts://broker.hivemq.com:8883,ws://broker.hivemq.com:8000/mqtt,wss://broker.hivemq.com:8884/mqtt,'
        'mqtts://broker.emqx.io:8883,ws://broker.emqx.io:8083/mqtt,wss://broker.emqx.io:8084/mqtt,'
        'mqtts://test.mosquitto.org:8886,ws://test.mosquitto.org:8080,wss://test.mosquitto.org:8081/mqtt',
    ).split(',')
    if uri.strip()
)
pytestmark = pytest.mark.skipif(
    os.environ.get('MQTT_PUBLIC_TESTS') != '1',
    reason='set MQTT_PUBLIC_TESTS=1 to run public broker interoperability tests',
)


@pytest.mark.asyncio
@pytest.mark.parametrize('broker_uri', PUBLIC_TRANSPORTS)
@pytest.mark.parametrize('protocol', ['3.1', '3.1.1', '5.0'])
@pytest.mark.parametrize('client_kind', ['sync', 'async'])
async def test_public_transport_round_trip(broker_uri: str, protocol: str, client_kind: str) -> None:
    await round_trip(broker_uri, protocol, client_kind)
