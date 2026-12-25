# mqtt-rs

[English](README.md) | [简体中文](README.zh-CN.md) | [GitHub](https://github.com/Malone-Dev-X/mqtt-rs) | [Documentation](https://malone-dev-x.github.io/mqtt-rs/en/)

A single-node MQTT engine in Rust, with a broker, client, CLI, and Python bindings.
Supports MQTT 3.1 (legacy), 3.1.1, and 5.0, including Properties, Reason Codes,
flow control, shared subscriptions, Will messages, and retained messages.

## Documentation

Start at [the English documentation](docs/en/index.md), organized as Getting
Started, User Guide, API Reference, Performance, Explanation, Historical Records,
Changelog, and License. Build **both languages** with
`uv run scripts/docs/build.py --strict`; output is `site/en` and `site/zh-CN`,
with English as the root default.

- **Getting Started**: [Installation](docs/en/installation.md),
  [Quick Start](docs/en/quick-start.md), and [Features](docs/en/features.md).
- **User Guide**: [Authentication and TLS](docs/en/guides/auth-tls.md),
  [shared subscriptions](docs/en/guides/shared-subs.md),
  [persistence](docs/en/guides/persistence.md), [`$SYS`](docs/en/guides/sys-topic.md),
  [configuration files](docs/en/guides/configuration.md), [CLI](docs/en/guides/cli.md),
  and [release preparation](docs/en/guides/releasing.md).
- **API Reference**: [Rust API](docs/en/api/rust.md),
  [Python API](docs/en/api/python.md), [localization](docs/en/api/localization.md),
  and [glossary](docs/en/api/glossary.md).
- **Performance**: [benchmarks](docs/en/performance/benchmarks.md) and
  [benchmark report](docs/en/performance/report.md).
- **Explanation and History**: [architecture](docs/en/explanation/architecture.md),
  [conformance](docs/en/explanation/conformance.md),
  [ADRs](docs/en/adr/index.md), and [release evidence](docs/en/history/releases.md).
- [Changelog](docs/en/changelog.md) and [License](docs/en/license.md).

## Quick start

```bash
cargo build -p rs-mqtt-cli
cargo build --release -p rs-mqtt-cli
```

### 1. Broker

```bash
# Local development only; this example is not reachable from other hosts.
./target/debug/mqtt broker --listen mqtt://127.0.0.1:1883
```

Authentication verifies credentials; it does **not** authorize topic access.
For a public listener, configure authentication, a topic ACL, and TLS together,
then use `--production`; see the [authentication and TLS guide](docs/en/guides/auth-tls.md).

### 2. Publish

```bash
# Inline payload
./target/debug/mqtt pub "sensors/temp" "22.5" --qos 1 --retain -u mqtt://127.0.0.1:1883
# stdin, input format, and properties
echo hello | ./target/debug/mqtt pub "sensors/log" --stdin --qos 0 -u mqtt://127.0.0.1:1883
./target/debug/mqtt pub "sensors/temp" "22.5" --prop k=v --format json -u mqtt://127.0.0.1:1883
```

### 3. Subscribe

```bash
# Wildcard and bounded message count
./target/debug/mqtt sub "sensors/+" --qos 1 --count 5 -u mqtt://127.0.0.1:1883
# Shared subscription
./target/debug/mqtt sub "jobs" --shared workers -u mqtt://127.0.0.1:1883
```

### 4. Python

```bash
maturin build --release --locked -m crates/mqtt-py/Cargo.toml
pip install target/wheels/pyrs_mqtt-*.whl
```

```python
import pyrs_mqtt

c = pyrs_mqtt.Client("mqtt://127.0.0.1:1883", client_id="py-1", keep_alive=30)
c.set_on_message(lambda m: print(m.topic, m.payload))
c.connect()
c.subscribe("sensors/+", {"qos": 1})
c.loop_start()
c.publish("sensors/1", b"22.5", qos=1)
```

`AsyncClient` exposes native asyncio coroutines for connection and I/O, and `Events`
supports `await next()` or `async for`:

```python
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

### Benchmark and configuration

```bash
./target/debug/mqtt bench -u mqtt://127.0.0.1:1883 --connections 100 \
  --rate 1000 --duration 10 --qos 1 --payload-size 1024 --fanout 1
# Random topic and payload per message
./target/debug/mqtt bench -u mqtt://127.0.0.1:1883 --generate --rate 200 --duration 5
./target/debug/mqtt config add dev --uri mqtt://127.0.0.1:1883
./target/debug/mqtt sub "x/+" -p dev -u mqtt://127.0.0.1:1883
```

Exit codes: 0 success / 1 general error / 2 usage error / 3 connection failure /
4 protocol error. `--color auto|always|never` defaults to TTY detection;
`NO_COLOR`/`TERM=dumb` override color. Pipeline data remains plain by default.

## Language selection

CLI `--lang auto|en|zh-CN` takes precedence over `MQTT_LANG`, standard locale
environment, platform language, and English fallback. `--lang auto` uses discovery.
Python `Client`, `AsyncClient`, `publish.single/multiple` accept keyword-only
`language="en"`; `"auto"` opts into standard discovery (excluding `MQTT_LANG`).
Read-only `client.language` exposes its immutable resolved language. Machine
labels, commands/options/config keys, MQTT data, exceptions/causes, and exit codes
keep their existing contracts. See [localization](docs/en/api/localization.md).

## Layout and evidence

[Architecture](docs/en/explanation/architecture.md) explains component contracts,
purity, actors, and backpressure. [Conformance](docs/en/explanation/conformance.md)
maps protocols to tests; [ADRs](docs/en/adr/index.md) preserve decisions;
[benchmark report](docs/en/performance/report.md) retains dated evidence.

## Unverified conditions

8C/16G reference-hardware SLOs and 24h soak remain unverified in the delivery
environment. One-way TLS and mTLS were historically exercised by
`crates/mqtt-py/tests/test_tls.py` (4 cases), and local WS/WSS plus the
2026-12-14 public TCP/TLS/WS/WSS matrix (72/72) are recorded in
[interop](docs/en/explanation/interop.md). See conformance and benchmark reports
for scope.

## Release

`0.1.0` is the first release candidate. See [CHANGELOG.md](CHANGELOG.md) and
[release preparation](docs/en/guides/releasing.md) for packaging, isolated installs,
checksums, and pre-upload checks. Python versions derive from workspace Cargo;
the ordinary Python ABI floor is 3.9. [MIT](LICENSE); each distributable crate
includes the same license.
