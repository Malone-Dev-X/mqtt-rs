---
title: "mqtt-rs"
description: "Overview of mqtt-rs, a single-node MQTT 3.1, 3.1.1, and 5.0 engine in Rust with a broker, client, CLI, and Python bindings."
tags:
  - docs
status: new
---

<div class="hero" markdown>

## mqtt-rs

<p><strong>A single-node MQTT engine in Rust, with a broker, client, CLI, and Python bindings.</strong></p>

[:material-rocket-launch: Get Started :material-arrow-right:](quick-start.md){ .md-button .md-button--primary }
[:material-code-braces: Browse API Reference](api/rust.md){ .md-button }
[:fontawesome-brands-github: View on GitHub](https://github.com/Malone-Dev-X/mqtt-rs){ .md-button }

<div class="badges" markdown>

- :material-check-decagram: MQTT 3.1 / 3.1.1 / 5.0
- :material-server-network: Broker + Client
- :material-console: `mqtt` CLI
- :material-language-python: Python 3.9+
- :material-shield-lock: TLS / mTLS / WS / WSS
- :material-database: Optional redb persistence

</div>

</div>

### Why mqtt-rs?

- **Complete stack in one workspace** — protocol types, codec, session state machine,
  router, transport, broker, client, CLI, and Python bindings share one tested implementation.
- **Protocol coverage** — MQTT 3.1 (legacy), 3.1.1, and 5.0, including Properties, Reason Codes,
  flow control, shared subscriptions, Will messages, retained messages, enhanced authentication,
  Topic Alias, and Retain Handling.
- **Explicit deployment boundaries** — safe local defaults, a `--production` guard, hashed authentication files, ACL files, TLS/mTLS, and optional redb persistence.
- **Localized diagnostics** — CLI and Python share typed Rust error variants with English and Simplified Chinese messages and credential-sanitized causes.

### Key Features

<div class="grid cards" markdown>

- :material-server: **Single-node broker** — MQTT 3.1, 3.1.1, and 5.0 routing, retained messages, sessions, shared subscriptions, Wills, limits, and optional persistence.
- :material-swap-horizontal: **Client engine** — reconnects, bounded offline buffering, ordered publications, acknowledgments, and an event stream.
- :material-console: **CLI** — `broker`, `pub`, `sub`, `bench`, `config`, `auth-hash`, and `completions` with stable exit codes and stdout discipline.
- :material-language-python: **Python bindings** — synchronous `Client`, `AsyncClient`, `Events`, callbacks, TLS/mTLS, `publish.single/multiple`, and type stubs.
- :material-lan-connect: **Transports** — TCP, TLS (`mqtts://`), WebSocket (`ws://`), and secure WebSocket (`wss://`), including mTLS.
- :material-database: **Persistence** — optional `redb` backend for sessions, retained messages, offline queues, and crash recovery.
- :material-bug-check: **Protocol conformance** — implementation paths mapped to regression tests, plus fuzz and soak baselines.
- :material-translate: **Localization** — `--lang` / `language=` selection in English and Simplified Chinese without changing machine interfaces.
- :material-speedometer: **Performance gates** — `mqtt bench`, CodSpeed/Divan benchmarks, and `pytest-codspeed` measurements.

</div>

### Quick Start

=== "Rust CLI"

    ```bash title="Build and start a broker"
    cargo build -p rs-mqtt-cli
    ./target/debug/mqtt broker --listen mqtt://127.0.0.1:1883
    ```

    ```bash title="Publish and subscribe"
    ./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 'sensors/#' --qos 1
    ./target/debug/mqtt pub -u mqtt://127.0.0.1:1883 sensors/temp 22.5 --qos 1
    ```

=== "Python"

    ```python title="Synchronous client"
    import pyrs_mqtt

    c = pyrs_mqtt.Client("mqtt://127.0.0.1:1883", client_id="py-1")
    c.set_on_message(lambda m: print(m.topic, m.payload))
    c.connect()
    c.subscribe("sensors/+", {"qos": 1})
    c.publish("sensors/1", b"22.5", qos=1)
    ```

### Architecture at a Glance

| Crate | Target | Role |
| --- | --- | --- |
| `rs-mqtt-proto` | `mqtt_proto` | Validated protocol values; `no_std + alloc` |
| `rs-mqtt-codec` | `mqtt_codec` | Framing and `tokio-util` codec |
| `rs-mqtt-session` | `mqtt_session` | Connection state machine; `no_std + alloc` |
| `rs-mqtt-router` | `mqtt_router` | Subscription trie, retained index, shared matching |
| `rs-mqtt-transport` | `mqtt_transport` | TCP, TLS, WebSocket byte streams and listeners |
| `rs-mqtt-broker` | `mqtt_broker` | Broker actors, registry, storage, authentication, ACL |
| `rs-mqtt-client` | `mqtt_client` | Reconnection, offline buffering, events |
| `rs-mqtt-cli` | `mqtt` binary | Command-line interface |
| `rs-mqtt-py` | `pyrs_mqtt` | PyO3 sync/asyncio Python bindings |
| `rs-mqtt-i18n` | `mqtt_i18n` | Embedded localization catalogs |

### Explore the Documentation

<div class="grid cards" markdown>

- :material-rocket-launch: **Getting Started** — [Installation](installation.md), [Quick Start](quick-start.md), and [Features](features.md).
- :material-book-open-variant: **User Guide** — [Authentication and TLS](guides/auth-tls.md), [Shared Subscriptions](guides/shared-subs.md), [Persistence](guides/persistence.md), [CLI](guides/cli.md), and [Configuration](guides/configuration.md).
- :material-code-braces: **API Reference** — [Rust API](api/rust.md), [Python API](api/python.md), [Localization](api/localization.md), and [Glossary](api/glossary.md).
- :material-chart-line: **Performance** — [Benchmarks](performance/benchmarks.md) and [Benchmark Report](performance/report.md).
- :material-sitemap: **Explanation** — [Architecture](explanation/architecture.md), [Conformance](explanation/conformance.md), [Security Posture](explanation/security-posture.md), and [Interoperability](explanation/interop.md).
- :material-history: **History** — [Architecture Decisions](adr/index.md), [Release Evidence](history/releases.md), [Changelog](changelog.md), and [License](license.md).

</div>
