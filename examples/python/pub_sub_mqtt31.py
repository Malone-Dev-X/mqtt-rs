"""Legacy MQTT 3.1 example connecting with `set_protocol_version('3')` (the numeric level alias).

Protocol-version mapping exposed by the binding:
- `set_protocol_version('3')` selects legacy MQTT 3.1 (`MQIsdp`/3); `'3.1.1'` and `'4'` select 3.1.1.
- Both endpoints use legacy 3.1 here to exercise the mqtt-py 3.1 API; Rust `V31` behavior is
  covered by unit tests.

Usage:
    python examples/python/pub_sub_mqtt31.py [broker-uri]

Exit status: 0 on roundtrip success; nonzero if the message is not received.
"""

import sys
import time

import pyrs_mqtt

TOPIC = 'demo/v311/rt'


def main() -> int:
    uri = sys.argv[1] if len(sys.argv) > 1 else 'mqtt://127.0.0.1:1883'

    got: list[pyrs_mqtt.Message] = []
    sub = pyrs_mqtt.Client(uri, client_id='v31-sub')
    sub.set_protocol_version('3')
    sub.set_on_message(lambda m: got.append(m))
    sub.connect()
    sub.subscribe(TOPIC, {'qos': 1})
    time.sleep(0.3)

    pub = pyrs_mqtt.Client(uri, client_id='v31-pub')
    pub.set_protocol_version('3')
    pub.connect()
    pub.publish(TOPIC, b'hello-v31', 1)
    pub.disconnect()

    deadline = time.time() + 5.0
    while time.time() < deadline and not any(m.payload == b'hello-v31' for m in got):
        time.sleep(0.1)
    sub.disconnect()

    if any(m.payload == b'hello-v31' for m in got):
        print('OK: legacy MQTT 3.1 roundtrip via set_protocol_version("3")')
        return 0
    print('FAIL: v3 message lost', file=sys.stderr)
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
