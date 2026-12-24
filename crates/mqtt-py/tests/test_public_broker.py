"""Opt-in public interoperability tests (MQTT_PUBLIC_TESTS=1), sending few non-retained messages."""

from __future__ import annotations

import os

import pytest
from public_smoke import round_trip

PUBLIC_BROKERS = tuple(
    uri.strip()
    for uri in os.environ.get(
        'MQTT_PUBLIC_BROKERS', 'mqtt://test.mosquitto.org:1883,mqtt://broker.hivemq.com:1883,mqtt://broker.emqx.io:1883'
    ).split(',')
    if uri.strip()
)
pytestmark = pytest.mark.skipif(
    os.environ.get('MQTT_PUBLIC_TESTS') != '1',
    reason='set MQTT_PUBLIC_TESTS=1 to run public broker interoperability tests',
)


@pytest.mark.asyncio
@pytest.mark.parametrize('broker_uri', PUBLIC_BROKERS)
@pytest.mark.parametrize('protocol', ['3.1', '3.1.1', '5.0'])
@pytest.mark.parametrize('client_kind', ['sync', 'async'])
async def test_public_broker_round_trip(broker_uri: str, protocol: str, client_kind: str) -> None:
    await round_trip(broker_uri, protocol, client_kind)
