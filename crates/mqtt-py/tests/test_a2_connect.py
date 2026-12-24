"""Connection timeout, reconnect delay, and TLS configuration on both clients."""

from __future__ import annotations

import time

import pyrs_mqtt
import pytest

from conftest import BROKER_URI


# ── connect_timeout ───────────────────────────────────────────────


def test_connect_timeout_set_get() -> None:
    """set_connect_timeout accepts an explicit timeout."""
    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-ct-set')
    c.set_connect_timeout(5)
    c.set_connect_timeout(None)
    c.set_connect_timeout(10)


def test_connect_timeout_none_blocks(broker: None) -> None:
    """connect_timeout=None permits normal initialization."""
    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-ct-none')
    c.set_connect_timeout(None)
    c.connect()
    c.disconnect()


# ── reconnect_delay_set ───────────────────────────────────────────


def test_reconnect_delay_set_exists() -> None:
    """Client accepts reconnect delay configuration."""
    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-rec-set')
    c.reconnect_delay_set(100, 5000)
    c.reconnect_delay_set(500, 30000)


def test_async_reconnect_delay_set_exists() -> None:
    """AsyncClient accepts reconnect delay configuration."""
    ac = pyrs_mqtt.AsyncClient()
    ac.reconnect_delay_set(100, 5000)
    ac.reconnect_delay_set(500, 30000)


# ── tls_set ───────────────────────────────────────────────────────


def test_tls_set_exists() -> None:
    """Client accepts optional PEM byte arguments for TLS configuration."""
    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-tls-set')
    c.tls_set(None, None, None)
    c.tls_set(b'ca-cert', None, None)
    c.tls_set(b'ca-cert', b'client-cert', b'client-key')


def test_async_tls_set_exists() -> None:
    """AsyncClient accepts TLS configuration."""
    ac = pyrs_mqtt.AsyncClient()
    ac.tls_set(None, None, None)
    ac.tls_set(b'ca', b'cert', b'key')


def test_tls_set_with_broker(broker: None) -> None:
    """Empty TLS configuration still connects to the plaintext local broker."""
    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-tls-broker')
    c.tls_set(None, None, None)
    c.connect()
    c.publish('pytest/tls/set', b'tls-ok', qos=0)
    c.disconnect()


# Connection, reconnect, and TLS API coverage.


def test_client_has_all_a2_methods() -> None:
    """Client exposes the expected connection configuration methods."""
    c = pyrs_mqtt.Client(BROKER_URI, client_id='py-a2-surface')
    for method in ['set_connect_timeout', 'reconnect_delay_set', 'tls_set', 'connect', 'disconnect']:
        assert hasattr(c, method), f'Client missing method: {method}'


def test_async_client_has_all_a2_methods() -> None:
    """AsyncClient exposes the expected connection configuration methods."""
    ac = pyrs_mqtt.AsyncClient()
    for method in ['set_connect_timeout', 'reconnect_delay_set', 'tls_set', 'connect', 'disconnect']:
        assert hasattr(ac, method), f'AsyncClient missing method: {method}'
