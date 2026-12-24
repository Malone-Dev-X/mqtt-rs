"""Real TLS and mutual-TLS handshakes with the rustls broker and client.

The shared BROKER_BIN selects the platform executable or MQTT_TEST_BROKER.
Test-only certificates in tests/certs include 127.0.0.1 in the server SAN
and have a ten-year validity period.
"""

from __future__ import annotations

import socket
import subprocess
import time
from pathlib import Path
from typing import Generator

import pytest
import pyrs_mqtt

from conftest import BROKER_BIN, PROJECT_ROOT

CERTS = Path(__file__).resolve().parent / 'certs'
TLS_URI = 'mqtts://127.0.0.1:18884'


@pytest.fixture()
def tls_broker() -> Generator[None, None, None]:
    """Start a function-scoped TLS broker on port 18884 with test certificates."""
    proc = subprocess.Popen(
        [
            BROKER_BIN,
            'broker',
            '--listen',
            TLS_URI,
            '--tls-cert',
            str(CERTS / 'server.crt'),
            '--tls-key',
            str(CERTS / 'server.key'),
            '-q',
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    for _ in range(50):
        time.sleep(0.1)
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(0.5)
            s.connect(('127.0.0.1', 18884))
            s.close()
            break
        except OSError:
            continue
    else:
        proc.terminate()
        proc.wait()
        raise RuntimeError('TLS broker did not become ready within 5 seconds')
    yield
    proc.terminate()
    proc.wait()


def test_tls_roundtrip(tls_broker: None) -> None:
    """A trusted CA permits a real TLS handshake and QoS 1 round trip."""
    ca = (CERTS / 'ca.crt').read_bytes()
    got: list[pyrs_mqtt.Message] = []
    c = pyrs_mqtt.Client(TLS_URI, client_id='tls-rt')
    c.tls_set(ca_pem=ca)
    c.set_on_message(lambda m: got.append(m))
    c.connect()
    c.subscribe('tls/rt', {'qos': 1})
    c.publish('tls/rt', b'via-tls', qos=1)
    time.sleep(1.0)
    c.disconnect()
    assert any(m.payload == b'via-tls' for m in got), f'no TLS delivery: {got}'


def test_tls_without_ca_no_delivery(tls_broker: None) -> None:
    """An empty trust store rejects the server certificate and delivers nothing.

    Observe for five seconds without blocking commands: connect initializes the
    background engine, whose failed handshakes retry with backoff. Rust transport
    tests separately verify rejection of CA material containing no certificates.
    """
    got: list[pyrs_mqtt.Message] = []
    c = pyrs_mqtt.Client(TLS_URI, client_id='tls-noca')
    c.set_on_message(lambda m: got.append(m))
    c.connect()
    time.sleep(5.0)
    c.disconnect()
    assert not got, f'delivery without CA verification (bypass): {got}'


TLS_MTLS_URI = 'mqtts://127.0.0.1:18885'


@pytest.fixture()
def tls_broker_mtls() -> Generator[None, None, None]:
    """Start an mTLS broker on port 18885 requiring a trusted client certificate."""
    proc = subprocess.Popen(
        [
            BROKER_BIN,
            'broker',
            '--listen',
            TLS_MTLS_URI,
            '--tls-cert',
            str(CERTS / 'server.crt'),
            '--tls-key',
            str(CERTS / 'server.key'),
            '--tls-client-ca',
            str(CERTS / 'ca.crt'),
            '-q',
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    for _ in range(50):
        time.sleep(0.1)
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(0.5)
            s.connect(('127.0.0.1', 18885))
            s.close()
            break
        except OSError:
            continue
    else:
        proc.terminate()
        proc.wait()
        raise RuntimeError('mTLS broker did not become ready within 5 seconds')
    yield
    proc.terminate()
    proc.wait()


def test_mtls_roundtrip(tls_broker_mtls: None) -> None:
    """A trusted client certificate permits a real mutual-TLS round trip."""
    ca = (CERTS / 'ca.crt').read_bytes()
    client_cert = (CERTS / 'client.crt').read_bytes()
    client_key = (CERTS / 'client.key').read_bytes()
    got: list[pyrs_mqtt.Message] = []
    c = pyrs_mqtt.Client(TLS_MTLS_URI, client_id='mtls-rt')
    c.tls_set(ca, client_cert, client_key)
    c.set_on_message(lambda m: got.append(m))
    c.connect()
    c.subscribe('mtls/rt', {'qos': 1})
    c.publish('mtls/rt', b'via-mtls', qos=1)
    time.sleep(1.0)
    c.disconnect()
    assert any(m.payload == b'via-mtls' for m in got), f'no mTLS delivery: {got}'


def test_mtls_without_client_cert_rejected(tls_broker_mtls: None) -> None:
    """Missing client certificates are denied by the default rustls verifier.

    Observe for five seconds while the background engine retries handshakes.
    """
    got: list[pyrs_mqtt.Message] = []
    c = pyrs_mqtt.Client(TLS_MTLS_URI, client_id='mtls-nocert')
    c.tls_set((CERTS / 'ca.crt').read_bytes(), None, None)
    c.set_on_message(lambda m: got.append(m))
    c.connect()
    time.sleep(5.0)
    c.disconnect()
    assert not got, f'delivery without client cert (bypass): {got}'
