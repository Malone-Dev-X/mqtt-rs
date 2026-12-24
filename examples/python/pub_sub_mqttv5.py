"""MQTT 5 example following the paho `pub_sub_mqttv5` pattern: User Properties and version selection.

Protocol-version mapping exposed by the binding:
- `set_protocol_version('5.0')` selects MQTT 5.
- `'3'` / `'3.1'` (numeric level / paho alias) selects legacy MQTT 3.1 (`MQIsdp`/3).
- `'3.1.1'` / `'4'` selects MQTT 3.1.1 (paho `MQTTv311` alias).

Usage:
    python examples/python/pub_sub_mqttv5.py [broker-uri]

Exit status: 0 if User Properties roundtrip intact; nonzero if they are lost.
"""

import sys
import time

import pyrs_mqtt


def main() -> int:
    uri = sys.argv[1] if len(sys.argv) > 1 else 'mqtt://127.0.0.1:1883'

    got: list[pyrs_mqtt.Message] = []
    sub = pyrs_mqtt.Client(uri, client_id='v5-sub')
    sub.set_protocol_version('5.0')
    sub.set_on_message(lambda m: got.append(m))
    sub.connect()
    sub.subscribe('demo/v5/props', {'qos': 1})
    time.sleep(0.3)

    pub = pyrs_mqtt.Client(uri, client_id='v5-pub')
    pub.set_protocol_version('5.0')
    pub.connect()
    status = pub.publish_properties('demo/v5/props', b'v5-payload', 1, False, [('sensor-id', 'a1'), ('unit', '°C')])
    pub.disconnect()

    deadline = time.time() + 5.0
    while time.time() < deadline and not any(m.payload == b'v5-payload' for m in got):
        time.sleep(0.1)
    sub.disconnect()

    msg = next((m for m in got if m.payload == b'v5-payload'), None)
    if msg is not None:
        print(f'publish status={status}; user properties received: {msg.properties}')
        if ('sensor-id', 'a1') in msg.properties and ('unit', '°C') in msg.properties:
            print('OK: v5 User Properties survived the roundtrip')
            return 0
    print('FAIL: v5 User Properties lost', file=sys.stderr)
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
