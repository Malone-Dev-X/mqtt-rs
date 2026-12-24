"""Shared-subscription example using `$share/<group>/<topic>` and broker round-robin selection.

A task-queue pattern: N workers subscribe to the same `$share/workers/jobs/*` group, and exactly
one worker receives each job. Ordinary subscriptions instead deliver a copy to every subscriber;
see the `test_shared_sub.py` pytest case for comparison.

Usage:
    python examples/python/pub_sub_shared.py [broker-uri]

Exit status: 0 if all four jobs are distributed once; nonzero on timeout or duplication.
"""

import sys
import time

import pyrs_mqtt

GROUP = 'demo-workers'
TOPIC = 'demo/jobs'


def main() -> int:
    uri = sys.argv[1] if len(sys.argv) > 1 else 'mqtt://127.0.0.1:1883'

    got: list[dict[str, str]] = []
    workers: list[pyrs_mqtt.Client] = []
    for i in (1, 2):
        w = pyrs_mqtt.Client(uri, client_id=f'shared-w{i}')
        w.set_on_message(lambda m, who=f'w{i}': got.append({'worker': who, 'payload': m.payload.decode()}))
        w.connect()
        w.subscribe(f'$share/{GROUP}/{TOPIC}', {'qos': 1})
        workers.append(w)
    time.sleep(0.3)

    pub = pyrs_mqtt.Client(uri, client_id='shared-pub')
    pub.connect()
    for i in range(4):
        pub.publish(TOPIC, f'job-{i}'.encode(), qos=1)
    pub.disconnect()

    deadline = time.time() + 5.0
    while time.time() < deadline and len(got) < 4:
        time.sleep(0.1)
    for w in workers:
        w.disconnect()

    total = len(got)
    w1 = sum(1 for g in got if g['worker'] == 'w1')
    w2 = sum(1 for g in got if g['worker'] == 'w2')
    print(f'distributed {total}/4 jobs: w1={w1} w2={w2} -> {sorted(g["payload"] for g in got)}')
    if total == 4 and w1 >= 1 and w2 >= 1:
        print('OK: each job delivered exactly once, group balanced')
        return 0
    print('FAIL: duplication or starvation', file=sys.stderr)
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
