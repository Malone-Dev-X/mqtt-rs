---
title: "Quick Start"
description: "Get started with mqtt-rs in minutes: build the CLI, start a broker, publish and subscribe, use retained and shared subscriptions, and try Python."
tags:
  - docs
status: new
---

## Quick Start

This guide takes your first message through `mqtt`: build the binary, start a
broker, publish and subscribe, use retained and shared subscriptions, and try
Python. Commands come from the repository examples; sample output is retained
historical output, not evidence that the protocol tests were rerun.

!!! tip "Continue after the tour"
    Continue with [authentication and TLS](guides/auth-tls.md), the
    [CLI guide](guides/cli.md), or [protocol conformance](explanation/conformance.md).

### 0. Prerequisites and build :lucide-hammer:

Install the Rust toolchain pinned by `rust-toolchain.toml`, then build:

```bash title="Build the CLI"
cargo build -p rs-mqtt-cli             # Debug build
cargo build --release -p rs-mqtt-cli   # Release build (LTO and stripping)
```

The executable is `target/debug/mqtt` or `target/release/mqtt` (`.exe` on Windows).
The following commands use the debug build. Select human-facing English with
`mqtt --lang en ...`, or Simplified Chinese with `mqtt --lang zh-CN ...`.

### 1. Start a broker :lucide-play-circle:

```bash title="Start a broker"
./target/debug/mqtt broker --listen mqtt://127.0.0.1:1883
```

- This loopback plaintext listener is for local development; repeat `--listen` only
  with addresses appropriate to the deployment.
- Authentication validates credentials but does not grant topic access. Public
  listeners require authentication, an ACL, TLS, and `--production`; see
  [authentication and TLS](guides/auth-tls.md).

### 2. Publish and subscribe :lucide-send-horizontal:

**Terminal A:** subscribe; add `--count 1` to exit after one message.

```bash title="Subscribe"
./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 'sensors/#' --qos 1
# Historical, language-invariant message output:
# sensors/temp 22.5 [qos:1]
```

**Terminal B:** publish at QoS 1 (at least once).

```bash title="Publish"
./target/debug/mqtt pub -u mqtt://127.0.0.1:1883 sensors/temp 22.5 --qos 1
```

- Filters support `+` for one level and `#` for multiple levels, including the parent.
  A leading wildcard does not match `$` topics.
- Delivery QoS is `min(publish QoS, subscription QoS)`. With both set to 1, output is
  `[qos:1]`; the default subscription QoS 0 yields `[qos:0]`.
- Choose one payload source: positional `pub TOPIC PAYLOAD`, `--stdin`, or `--file`.
- `sub --format raw|json|hex|base64` selects output; `pub --format` selects input decoding.
- Exit codes are `0` success, `1` general error, `2` usage error, `3` connection failure,
  `4` protocol error.

### 3. Retained messages :lucide-save:

A **new subscription** immediately receives the last retained value, even at QoS 0.
An empty payload with `--retain` deletes that retained value.

```bash title="Publish and receive a retained value"
# Terminal B: store a retained value
./target/debug/mqtt pub -u mqtt://127.0.0.1:1883 sensors/temp 30.0 --retain --qos 1

# Terminal A: a new subscription receives it immediately
./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 'sensors/temp' --count 1
# Historical, language-invariant output: sensors/temp 30.0 [qos:0]
```

For MQTT 5, Retain Handling is 0 (always), 1 (only a new subscription), or 2 (never).
See [retained and Will conformance](explanation/conformance.md).

### 4. Shared subscriptions :lucide-share-2:

`$share/{group}/{filter}` selects **one member** per message within a group.
The default round-robin strategy supports load-balanced work queues.

```bash title="Two shared workers"
# Run each worker in its own terminal
./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 'jobs' --shared workers --count 1
./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 'jobs' --shared workers --count 1

# Publish two jobs
./target/debug/mqtt pub -u mqtt://127.0.0.1:1883 jobs task-1 --qos 1
./target/debug/mqtt pub -u mqtt://127.0.0.1:1883 jobs task-2 --qos 1
# Historical observation: worker1 received task-1; worker2 received task-2.
```

### 5. Python bindings :lucide-terminal:

Build and install a wheel using the intended interpreter:

```bash title="Build a Python wheel"
maturin build -m crates/mqtt-py/Cargo.toml -i .venv-uv/Scripts/python.exe --out target/wheels
uv pip install --python .venv-uv/Scripts/python.exe --reinstall target/wheels/pyrs_mqtt-*.whl
```

Register callbacks with `set_on_message`. Assigning `on_message` is unsupported;
the exposed callback property is read-only.

```python title="Synchronous Python client"
import pyrs_mqtt

got = []
c = pyrs_mqtt.Client("mqtt://127.0.0.1:1883", client_id="py-1", keep_alive=30)
c.set_on_message(lambda m: got.append((m.topic, m.payload, m.qos)))
c.connect()
c.subscribe("sensors/+", {"qos": 1})  # Options are a dict, not a qos= keyword
c.loop_start()                      # Background pump already exists; this is a no-op
c.publish("sensors/1", b"22.5", qos=1)

# Historical callback result: [('sensors/1', b'22.5', 1)]
```

`AsyncClient` exposes native asyncio coroutines for connection and I/O, and `Events`
supports `await next()` or `async for`. No `pyo3_async_runtimes` setup is required.

```python title="Python with asyncio"
import asyncio, pyrs_mqtt

async def main():
    c = pyrs_mqtt.AsyncClient()
    await c.connect("mqtt://127.0.0.1:1883", "py-async")  # Initialize the background engine
    await c.subscribe("sensors/+", {"qos": 1})
    await c.publish("sensors/2", b"23.1", qos=1)
    events = c.events()
    msg = await asyncio.wait_for(events.next(), timeout=5.0)
    print(msg.topic, msg.payload)
    await c.disconnect()

asyncio.run(main())
```

Python defaults to English. Pass keyword-only `language="zh-CN"` for Chinese
diagnostics or `language="auto"` to opt into locale discovery. `client.language`
reports the immutable resolved language. More examples, including
`publish.single/multiple`, Will, TLS, v5, and 3.1, live in `examples/python/`.

### 6. Next steps :lucide-arrow-right-circle:

- [Authentication and TLS](guides/auth-tls.md), [shared subscriptions](guides/shared-subs.md),
  [redb persistence](guides/persistence.md), [`$SYS`](guides/sys-topic.md), and [benchmarks](performance/benchmarks.md).
- [CLI guide](guides/cli.md): all command families and their options.
- [Architecture](explanation/architecture.md): purity, actors, and backpressure.
- [Conformance](explanation/conformance.md): features mapped to tests.
- [Security posture](explanation/security-posture.md): historical comparisons and deployment boundaries.

[Authentication and TLS](guides/auth-tls.md){ .md-button .md-button--primary }
[API reference](api/rust.md){ .md-button }
[Architecture](explanation/architecture.md){ .md-button }
