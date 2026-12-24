"""Last Will example following the paho `pub_sub_lwt` pattern.

Common device pattern: publish retained `online` on startup and configure a retained `offline` Will.
If the device disconnects abnormally without a DISCONNECT packet, the broker publishes the Will;
subscribers can monitor the status topic without a separate heartbeat.

This example simulates an abnormal disconnect with a child process: it connects with a Will and
exits without calling `disconnect`, closing TCP without a DISCONNECT packet so the broker
publishes the Will.

Usage:
    python examples/python/pub_sub_lwt.py [broker-uri]

Exit status: 0 if the Will arrives before the deadline; nonzero if it is not observed.
"""

import subprocess
import sys
import time

import pyrs_mqtt

WILL_TOPIC = 'demo/status/device-42'

CHILD = (
    'import time, sys\n'
    'import pyrs_mqtt\n'
    f"c = pyrs_mqtt.Client(sys.argv[1], client_id='device-42',\n"
    f"                      will=({WILL_TOPIC!r}, b'offline', 1, True))\n"
    'c.connect()\n'
    'time.sleep(1.5)  # Intentionally skip disconnect so process exit is abnormal.\n'
)


def main() -> int:
    uri = sys.argv[1] if len(sys.argv) > 1 else 'mqtt://127.0.0.1:1883'

    got: list[pyrs_mqtt.Message] = []
    watcher = pyrs_mqtt.Client(uri, client_id='lwt-watcher')
    watcher.set_on_message(lambda m: got.append(m))
    watcher.connect()
    watcher.subscribe(WILL_TOPIC, {'qos': 1})
    time.sleep(0.3)  # Allow the watcher subscription to reach the broker first.

    child = subprocess.run([sys.executable, '-c', CHILD, uri], timeout=30)
    assert child.returncode == 0, 'child exited for the wrong reason'

    deadline = time.time() + 10.0
    while time.time() < deadline and not any(m.payload == b'offline' for m in got):
        time.sleep(0.1)
    watcher.disconnect()

    if any(m.payload == b'offline' for m in got):
        print(f'LWT published by broker after abnormal exit: {WILL_TOPIC} = "offline"')
        return 0
    print('timeout: LWT not observed', file=sys.stderr)
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
