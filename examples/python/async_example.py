"""AsyncClient example with a Paho `AsyncClient`-style interface.

The engine runs on a background Tokio thread and communicates through an event channel. Python's
`connect/subscribe/publish/disconnect` methods are synchronous bridges to the engine, and
`Events.next()` blocks until a message arrives or the engine disconnects. In an asyncio host, wrap
it with `asyncio.to_thread` so the blocking receive does not stall the event loop, as in
`crates/mqtt-py/tests/test_async_client.py`.

Prerequisites: build and install the `pyrs_mqtt` wheel (`maturin develop` or `pip install .`),
and run a broker on local port 1883 (for example, `mqtt broker`).

Usage:
    python examples/python/async_example.py [broker-uri]

Exit status: 0 on success; nonzero if connection or subscription fails.
"""

import asyncio
import sys

import pyrs_mqtt


async def main() -> int:
    uri = sys.argv[1] if len(sys.argv) > 1 else 'mqtt://127.0.0.1:1883'

    c = pyrs_mqtt.AsyncClient()
    c.connect(uri, 'py-async-1')  # Blocks until the initial connection is established.
    c.subscribe('sensors/+', {'qos': 1})
    c.publish('sensors/2', b'23.1', qos=1)  # Returns 0 when sent or 1 when queued offline.

    events = c.events()
    try:
        # Run the blocking receive in a worker thread so asyncio can keep progressing.
        msg = await asyncio.wait_for(asyncio.to_thread(events.next), timeout=5.0)
    except TimeoutError:
        print('timeout: no message received (broker 未运行或主题不匹配)', file=sys.stderr)
        c.disconnect()
        return 1

    if msg is not None:
        print(f'[async] {msg.topic} qos={msg.qos} retain={msg.retain} payload={msg.payload!r}')
        c.disconnect()
        return 0

    print('event stream closed: no message', file=sys.stderr)
    c.disconnect()
    return 1


if __name__ == '__main__':
    raise SystemExit(asyncio.run(main()))
