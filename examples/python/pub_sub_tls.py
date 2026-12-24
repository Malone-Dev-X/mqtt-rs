"""TLS example following the paho `pub_sub_tls` pattern with a CA-verified `mqtts://` handshake.

The broker serves TLS with rustls (`mqtt broker --listen mqtts://... --tls-cert --tls-key`). The
client's `tls_set(ca_pem, cert_pem, key_pem)` accepts:
- only `ca_pem` to verify the server certificate (one-way TLS, as used here);
- `cert_pem` and `key_pem` to present a client certificate (mTLS, when the broker requires one).

Certificate fixtures are in `crates/mqtt-py/tests/certs/` (CA and server certificate with
127.0.0.1/localhost SANs).

Usage:
    # 1. Start a TLS broker.
    cargo run -p rs-mqtt-cli -- broker --listen mqtts://127.0.0.1:18884 \
        --tls-cert crates/mqtt-py/tests/certs/server.crt \
        --tls-key crates/mqtt-py/tests/certs/server.key
    # 2. Run this example.
    python examples/python/pub_sub_tls.py [broker-uri] [ca-pem]

Exit status: 0 on a successful TLS roundtrip; nonzero if the handshake or delivery fails.
"""

import pathlib
import sys
import time

import pyrs_mqtt

CERTS = pathlib.Path(__file__).resolve().parents[2] / 'crates' / 'mqtt-py' / 'tests' / 'certs'


def main() -> int:
    uri = sys.argv[1] if len(sys.argv) > 1 else 'mqtts://127.0.0.1:18884'
    ca_path = pathlib.Path(sys.argv[2]) if len(sys.argv) > 2 else CERTS / 'ca.crt'
    ca = ca_path.read_bytes()

    got: list[pyrs_mqtt.Message] = []
    c = pyrs_mqtt.Client(uri, client_id='tls-example')
    c.tls_set(ca, None, None)
    c.set_on_message(lambda m: got.append(m))
    c.connect()
    c.subscribe('demo/tls', {'qos': 1})
    c.publish('demo/tls', b'over-tls', qos=1)

    deadline = time.time() + 5.0
    while time.time() < deadline and not any(m.payload == b'over-tls' for m in got):
        time.sleep(0.1)
    c.disconnect()

    if any(m.payload == b'over-tls' for m in got):
        print(f'TLS roundtrip OK: {uri} (server cert verified against {ca_path.name})')
        return 0
    print('timeout: no delivery over TLS', file=sys.stderr)
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
