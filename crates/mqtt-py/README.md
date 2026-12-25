# pyrs-mqtt

[English](README.md) | [简体中文](README.zh-CN.md)

Rust-powered MQTT 3.1, 3.1.1 and 5.0 clients for CPython 3.9 and later.
The distribution name is `pyrs-mqtt`; import it as `pyrs_mqtt`.
Version 0.1.0 is the first release candidate.

## Build and install

From the mqtt-rs workspace root, using the intended Python interpreter:

```bash
python -m pip install "maturin>=1.9.3,<2.0"
python -m maturin build --release --locked -m crates/mqtt-py/Cargo.toml
python -m pip install --no-index --find-links target/wheels pyrs-mqtt==0.1.0
```

Building from source requires Rust and a platform C/C++ linker.
An ordinary CPython build uses the stable ABI starting at Python 3.9.
Free-threaded stable-ABI wheels are built separately for Python 3.15 and later.
Install only a wheel compatible with the interpreter and platform in use.

## Synchronous client

Start an MQTT broker on `127.0.0.1:1883`, then run:

```python
import threading

import pyrs_mqtt

received = threading.Event()
client = pyrs_mqtt.Client("mqtt://127.0.0.1:1883", client_id="python-example")
client.set_protocol_version("5.0")
client.set_connect_timeout(5)
client.set_on_message(lambda message: (print(message.topic, message.payload), received.set()))

try:
    client.connect()
    client.subscribe("example/python", {"qos": 1})
    client.publish("example/python", b"hello", qos=1)
    if not received.wait(5):
        raise TimeoutError("no MQTT message received")
finally:
    client.disconnect()
```

Callbacks execute serially on a background worker; callbacks triggered by an
explicit `disconnect()` run on the caller's thread. Synchronize access to shared
state. Callback exceptions are reported through `sys.unraisablehook`.
`subscribe()` returns after a matching successful SUBACK. Broker rejection,
connection loss and a missing SUBACK raise an error; the SUBACK wait limit is
10 seconds. Subscription callbacks run only after a successful confirmation.

## Protocol selection

- `"3.1"` or `"3"`: MQTT 3.1 (`MQIsdp`, protocol level 3).
- `"3.1.1"` or `"4"`: MQTT 3.1.1 (`MQTT`, protocol level 4), the default.
- `"5.0"` or `"5"`: MQTT 5.0 (`MQTT`, protocol level 5).

Set the protocol before connecting. Invalid version strings raise `ValueError`.

## asyncio integration

`AsyncClient` supplies a background driver, native asyncio coroutine methods
(`connect`, `publish`, `publish_properties`, `subscribe`, `subscribe_many`, `unsubscribe`,
and `disconnect`), and an asynchronous `Events` message stream. Configuration and
callback accessors remain synchronous. Await `Events.next()` or iterate with
`async for`; `await events.next()` returns `None` after the stream closes, and a
background disconnect yields an empty `Message`. Cancelling a pending `next()` does
not discard queued events.

## Diagnostic language

`Client`, `AsyncClient`, and `publish.single/multiple` accept keyword-only
`language="en"`. Use `language="zh-CN"` for Simplified Chinese, or
`language="auto"` to opt into standard locale/platform discovery (excluding
CLI-only `MQTT_LANG`). Read-only `client.language` exposes the resolved snapshot
used by background commands and callback logs. Exception types, `__cause__`,
callback signatures, and MQTT data remain unchanged. Python/PyO3 conversion
errors, user exceptions, and opaque system/dependency details are not translated.

The complete English API descriptions are in repository
`docs/en/api/python.md`; signatures are read from the single `.pyi`
source at build time.

## Validation and release scope

Test dependencies are available through the `test` extra. From a source checkout,
install them into the interpreter used to test the built wheel:

```bash
uv pip install --python .venv-uv -r crates/mqtt-py/pyproject.toml --extra test
uv run --no-project --python .venv-uv python -m pytest crates/mqtt-py/tests/
```

The Python suite covers callbacks, concurrency, MQTT 3.1/3.1.1/5.0,
subscription acknowledgements, TLS and mTLS. Optional public-broker tests
use `MQTT_PUBLIC_TESTS=1`; `MQTT_PUBLIC_BROKERS` overrides the comma-separated
broker URI list. Public tests cover TCP client interoperability with
Mosquitto and HiveMQ; they do not validate public TLS or WebSocket transports.

Prebuilt wheel availability depends on the release platform matrix.
WebSocket handshake coverage and long-duration production SLO validation
remain release limitations. See the workspace release guide for the exact
checks and platforms validated for a candidate.

## License

MIT. The license text is included in source and wheel distributions.
