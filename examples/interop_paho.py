#!/usr/bin/env python3
"""paho-mqtt interoperability with the mqtt-rs broker and a real TLS handshake (run under WSL).

Evidence from a paho-python client connecting to the broker:
  1) Plain TCP on 18883: subscribe, publish, and receive the subscribed message (QoS 1 roundtrip).
  2) TLS on 18884: mqtts connection with paho verifying the server certificate against the CA
     (`CERT_REQUIRED`), followed by CONNACK and publish/subscribe.
Passing both checks demonstrates cross-client interoperability and a real TLS handshake.
"""

import os
import ssl
from pathlib import Path
import time
import paho.mqtt.client as mqtt

CA_CERT = os.environ.get('MQTT_CA_CERT', str(Path(__file__).resolve().parents[1] / 'crates/mqtt-py/tests/certs/ca.crt'))


def plain_roundtrip():
    print('[plain] connect 127.0.0.1:18883 ...')
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id='paho-plain')
    got = []

    def on_msg(cl, ud, msg):
        got.append(msg)

    c.on_connect = lambda cl, ud, f, rc: print(f'[plain] CONNACK rc={rc} (0=ok)')
    c.on_message = on_msg
    c.connect('127.0.0.1', 18883)
    c.loop_start()
    c.subscribe('interop/+', qos=1)
    time.sleep(0.3)
    r = c.publish('interop/temp', payload=b'22.5', qos=1)
    r.wait_for_publish(timeout=5)
    time.sleep(0.5)
    c.loop_stop()
    assert got, 'plain: no message received'
    assert got[0].topic == 'interop/temp' and got[0].payload == b'22.5', got[0]
    print(f'[plain] OK received {got[0].topic}={got[0].payload} qos={got[0].qos}')
    c.disconnect()


def tls_roundtrip():
    print('[tls] connect mqtts 127.0.0.1:18884 (CA-verified CERT_REQUIRED) ...')
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id='paho-tls')
    got = []

    def on_msg(cl, ud, msg):
        got.append(msg)

    c.on_message = on_msg
    c.tls_set(ca_certs=CA_CERT, cert_reqs=ssl.CERT_REQUIRED)
    c.connect('127.0.0.1', 18884)
    c.loop_start()
    c.subscribe('sec/+', qos=1)
    time.sleep(0.3)
    c.publish('sec/x', payload=b'via-tls', qos=1)
    time.sleep(0.5)
    c.loop_stop()
    assert got, 'tls: no message received'
    print(f'[tls] OK received {got[0].topic}={got[0].payload} over mqtts (real handshake)')
    c.disconnect()


if __name__ == '__main__':
    plain_roundtrip()
    tls_roundtrip()
    print('PAHO INTEROP + TLS: PASS')
