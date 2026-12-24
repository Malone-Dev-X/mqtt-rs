"""Synchronous example with a Paho-style interface.

Prerequisites: build and install the `pyrs_mqtt` wheel (`maturin develop` or `pip install .`),
and run a broker on local port 1883 (for example, `mqtt broker`).

Usage:
    python examples/python/sync_example.py [broker-uri]

Exit status: 0 on success; nonzero if connection or subscription fails.
"""

import sys
import time

import pyrs_mqtt


def main() -> int:
    uri = sys.argv[1] if len(sys.argv) > 1 else 'mqtt://127.0.0.1:1883'

    received: list[str] = []

    def on_message(m: pyrs_mqtt.Message) -> None:
        # Callbacks run in a Python context holding the GIL, so exceptions stay on the Python side.
        received.append(m.topic)
        print(f'[sub] {m.topic} qos={m.qos} retain={m.retain} payload={m.payload!r}')

    c = pyrs_mqtt.Client(uri, client_id='py-sync-1', keep_alive=30)
    c.set_on_message(on_message)
    c.connect()
    c.subscribe('sensors/+', {'qos': 1})
    c.loop_start()  # No-op kept for Paho API compatibility; the engine already owns a background thread.

    # Publish at QoS 1 and wait for the broker to route the message back through sensors/+.
    c.publish('sensors/1', b'22.5', qos=1)

    # Allow the event pump time to deliver the online message.
    deadline = time.time() + 5.0
    while time.time() < deadline and not received:
        time.sleep(0.1)

    if received:
        print('received:', received)
        c.disconnect()
        return 0

    print('timeout: no message received (broker 未运行或主题不匹配)', file=sys.stderr)
    c.disconnect()
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
