"""AsyncClient coroutine example with an `Events` message stream.

The engine runs on a background Tokio thread while `AsyncClient` exposes native
asyncio awaitables for connect, publish, subscribe, unsubscribe, and disconnect.
`Events` supports `await events.next()` and `async for message in events` without
`asyncio.to_thread`.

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
    await c.connect(uri, 'py-async-1')
    try:
        await c.subscribe('sensors/+', {'qos': 1})
        await c.publish('sensors/2', b'23.1', qos=1)  # 0 when sent or 1 when queued offline.

        events = c.events()
        try:
            msg = await asyncio.wait_for(events.next(), timeout=5.0)
        except TimeoutError:
            print('timeout: no message received (broker 未运行或主题不匹配)', file=sys.stderr)
            return 1

        if msg is not None:
            print(f'[async] {msg.topic} qos={msg.qos} retain={msg.retain} payload={msg.payload!r}')
            return 0

        print('event stream closed: no message', file=sys.stderr)
        return 1
    finally:
        await c.disconnect()


if __name__ == '__main__':
    raise SystemExit(asyncio.run(main()))
