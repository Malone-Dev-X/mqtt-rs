"""Retained-message example following the paho `pub_sub_retain` pattern.

The broker stores the latest retained publication for each topic and delivers it as soon as a new
subscriber subscribes, without waiting for another online publication. An empty retained payload
clears the stored value.

Usage:
    python examples/python/pub_sub_retain.py [broker-uri]

Exit status: 0 on success; nonzero if the retained message does not arrive before the deadline.
"""

import sys
import time

import pyrs_mqtt


def main() -> int:
    uri = sys.argv[1] if len(sys.argv) > 1 else 'mqtt://127.0.0.1:1883'
    topic = 'demo/retain/latest'

    # Publish the retained value after clearing any previous value on this topic.
    p = pyrs_mqtt.Client(uri, client_id='retain-pub')
    p.connect()
    p.publish(topic, b'', qos=1, retain=True)  # Clear any previous retained value.
    p.publish(topic, b'last-value', qos=1, retain=True)
    p.disconnect()

    # Subscribe after publishing to verify delivery does not depend on an online publisher.
    got: list[pyrs_mqtt.Message] = []
    s = pyrs_mqtt.Client(uri, client_id='retain-sub')
    s.set_on_message(lambda m: got.append(m))
    s.connect()
    s.subscribe(topic, {'qos': 1})

    deadline = time.time() + 5.0
    while time.time() < deadline and not any(m.payload == b'last-value' for m in got):
        time.sleep(0.1)
    s.disconnect()

    if any(m.payload == b'last-value' for m in got):
        print(f'retained value delivered on subscribe: {topic} = "last-value"')
        return 0
    print('timeout: retained value not delivered', file=sys.stderr)
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
