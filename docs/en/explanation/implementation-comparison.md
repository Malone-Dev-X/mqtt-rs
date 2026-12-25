---
title: "Implementation Comparison"
description: "Compare mqtt-rs components and APIs with other MQTT protocol libraries, codecs, clients, CLIs, and Paho."
tags:
  - docs
status: new
---

## Implementation Comparison

Compare responsibilities, protocols, runtime models, and API behavior before
reusing a component. Similar names do not establish inheritance, compatibility,
or interchangeability. External evidence was checked on **2026-11-27**, using the
versions listed below and Paho's official Python 2.x docs. mqtt-rs evidence refers
to the `0.1.0` candidate and historical local tests.

### Component layers

| Implementation | Primary role | Relationship to mqtt-rs |
| --- | --- | --- |
| akasamq `mqtt-proto 0.4.0` | MQTT 3.1/3.1.1/5.0 types and sync/async codecs, `no_std` | Spans our protocol/codec boundaries; a complete client/broker was not established |
| actix `mqtt-codec 0.3.0` | Packet types and Actix codec; package describes MQTT 3.1.1 | Overlaps codec responsibilities; depends on `actix-codec 0.2`, `bytes 0.5` |
| Galhad `mqtt-client 0.0.0` | Published `src/lib.rs` contains only the `2 + 2 == 4` template test | No MQTT client implementation to compare in that version; package names prove no capability |
| cyloncore `mqtt-cli 0.1.0` | rumqttc-based MQTT 5 CLI | `pub`/`echo` overlap publish/subscribe; `list` collects observed topics |
| Eclipse Paho Python 2.x | Python MQTT client, network loop, callbacks | Direct client-use comparison to `pyrs_mqtt`; no broker |
| mqtt-rs | Protocol, codec, session state machine, router, transport, broker, client, CLI, Python | Several layers; compare individual components |

Rust packages use `rs-mqtt-*`; short names here identify source components.
Library targets/imports remain `mqtt_proto`, etc.; executable `mqtt`, Python
distribution `pyrs-mqtt`, import `pyrs_mqtt`.

Both akasamq and our core support three protocol versions and `no_std`; it is not
unique to mqtt-rs. Our `no_std + alloc` gates cover `mqtt-proto` and `mqtt-session`.
Our codec uses `std` and `tokio-util`; passing `--no-default-features` alone does
not prove a no-standard-library target build.

Old metadata for one Actix codec release does not establish that the whole Actix
MQTT ecosystem is unmaintained. `mqtt-codec 0.3.0` is not the entire `actix-mqtt` project.

### CLI capabilities

| Capability | cyloncore `mqtt-cli 0.1.0` | mqtt-rs `mqtt` |
| --- | --- | --- |
| Pub/sub | `pub` publishes, `echo` prints subscriptions; source uses QoS 1 | `pub`/`sub`, selectable QoS |
| Topic discovery | `list` subscribes to `#` and collects observed topics; not a broker directory query | `sub` observes matching topics; no equivalent `list` |
| Protocol engine | `rumqttc::v5` | Own client, codec, and session components |
| Embedded broker | No broker subcommand in that release | `broker` with auth/TLS and optional redb |
| Benchmark/operations | No corresponding commands in that release | `bench`, `config`, `auth-hash`, `completions` |

A small independent CLI may suffice for client-only use. Combining a broker,
client, and benchmark binary helps end-to-end debugging; it does not establish
superior performance or stability.

### Python and Paho

Both connect, publish, subscribe, and invoke callbacks; both cover MQTT
3.1/3.1.1/5.0, QoS 0/1/2, Will, retained messages, and TLS. Main differences are
implementation, loop ownership, and completion semantics.

| Dimension | Eclipse Paho Python 2.x | `pyrs_mqtt` |
| --- | --- | --- |
| Implementation | Python client | PyO3 binding to Rust/Tokio, not a Paho wrapper |
| Network loop | `loop_start`, `loop_forever`, or external-loop integration | Background driver; network callbacks can run on background threads, some callbacks on API-call paths |
| Subscription completion | `(result, mid)` return; matching `on_subscribe` confirms SUBACK | Waits for successful matching SUBACK; rejection, disconnect, or 10-second timeout raises |
| Publication callback | QoS 1/2 `on_publish` after PUBACK/PUBCOMP | Background `on_publish(Message)` after a successful QoS 0 write, QoS 1 PUBACK, or QoS 2 PUBCOMP; publish returns acceptance status |
| asyncio | Socket callbacks, `loop_read/write/misc`, asyncio examples | Native asyncio coroutines for `AsyncClient.connect/publish/subscribe/subscribe_many/unsubscribe/disconnect` and `Events.next()`/`async for`; synchronous configuration accessors and blocking `Client` remain |
| Transports | TCP/TLS/WebSocket and Unix sockets on some platforms | TCP/TLS/WebSocket layer; local Python TCP/TLS/mTLS tests and the public TCP/TLS/WS/WSS matrix (72/72 on 2026-12-14) in [interop](interop.md) |
| State after process restart | Officially, `clean_session=False` state is memory-only | Pending client exchanges/queues survive network reconnects in memory; Session Present resumes phases/IDs, a new session republishes messages; broker redb does not persist client state |
| Package/platform | Established independent ecosystem; check release-specific support | Candidate locally tested on Windows CPython 3.9 and 3.15t; Linux/macOS artifacts unverified |

Migrate constructor parameters, callbacks, returns, exceptions, and completion
timing individually. Paho `MQTT_ERR_SUCCESS` is not broker subscription acceptance;
`AsyncClient` exposes awaitable I/O methods and events while its configuration,
callback accessors, and synchronous `Client` facade keep their blocking surface.

QoS 2 handling or one passing test does not establish application end-to-end
exactly-once behavior across arbitrary crashes. No common workload/hardware
measurement exists here, so no throughput/latency ranking is claimed.

### Selection and evidence

- For protocol/codec reuse, compare versions, `no_std` target, and runtime dependencies in both projects.
- Paho is a direct Python functional reference; check our background threads, SUBACK waits, and verified platforms.
- Same-repository broker/Rust/Python/CLI debugging is mqtt-rs's combined use case.
- Historical candidate evidence: 240 Rust all-feature tests passed; Python 3.9 and
  3.15t each had 101 passed / 13 skipped. Public tests default off; these numbers
  do not establish public transport or long-term production validation.

See [interop](interop.md), [conformance](conformance.md), and [Python API](../api/python.md).

### Sources

1. [akasamq mqtt-proto 0.4.0](https://crates.io/crates/mqtt-proto/0.4.0),
   [published README](https://docs.rs/crate/mqtt-proto/0.4.0/source/README.md).
2. [Actix mqtt-codec 0.3.0](https://docs.rs/mqtt-codec/0.3.0/mqtt_codec/).
3. [Galhad mqtt-client 0.0.0 source](https://docs.rs/crate/mqtt-client/0.0.0/source/src/lib.rs).
4. [cyloncore mqtt-cli 0.1.0 source](https://docs.rs/crate/mqtt-cli/0.1.0/source/src/main.rs),
   [dependencies](https://crates.io/crates/mqtt-cli/0.1.0/dependencies).
5. [Paho official README](https://github.com/eclipse-paho/paho.mqtt.python),
   [client API](https://eclipse.dev/paho/files/paho.mqtt.python/html/client.html),
   [network loop and limits](https://eclipse.dev/paho/files/paho.mqtt.python/html/).
