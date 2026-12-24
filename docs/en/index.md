# mqtt-rs

A single-node MQTT engine in Rust, with a broker, client, CLI, and Python bindings.
Supports MQTT 3.1 (legacy), 3.1.1, and 5.0, including Properties, Reason Codes,
flow control, shared subscriptions, Will messages, and retained messages.

> Suggested reading: **run the tutorial → solve a specific task with a how-to guide →
> understand the design → look up an API**. Each page can also be read independently.

## Getting started

[Getting started](tutorial/getting-started.md) walks through building, starting a
broker, publishing and subscribing, retained messages, shared subscriptions, and Python.

## How-to guides

- [Authentication and TLS / mTLS](guides/auth-tls.md): `--auth-file`, `mqtts://`, and mutual certificates.
- [Shared subscriptions](guides/shared-subs.md): load balancing with `$share/{group}/{filter}`.
- [Persistence with redb](guides/persistence.md): retain committed data across restarts.
- [`$SYS` system topics](guides/sys-topic.md): connections, messages, and byte counters.
- [Benchmarking and performance gates](guides/bench.md): `bench`, `--generate`, multiple processes, CodSpeed/Divan microbenchmarks, and `pytest-codspeed`.
- [Release preparation](guides/releasing.md): versions, packaging, isolated installation, checksums, and pre-upload checks.

## Explanation

- [Architecture](explanation/architecture.md): dependency graph, purity boundaries, actors, backpressure, observability, and extension points.
- [Protocol conformance](explanation/conformance.md): MQTT 3.1/3.1.1/5.0 features mapped to tests, coverage, and CLI/client contracts.
- [Security posture](explanation/security-posture.md): historical issue comparisons, checked defenses, and production configuration boundaries.
- [Interoperability](explanation/interop.md): cross-connection regression baseline and external tools.
- [Implementation comparison](explanation/implementation-comparison.md): protocol libraries, codecs, clients, CLI, and Paho APIs.
- [HCI evaluation](explanation/hci.md): CLI ergonomics, errors, exit codes, pipelines, and terminal presentation.
- [Benchmark report](explanation/bench-report.md): historical local measurements, SLO targets, and unverified work.
- [Architecture decision records](adr/index.md): ADR-0001 through ADR-0019 and the original Chinese evidence.

## Reference

- [CLI](reference/cli.md): `broker/pub/sub/bench/config/auth-hash/completions` and language selection.
- [Configuration files](reference/configuration.md): broker TOML fields and CLI connection profiles.
- [Rust API](reference/api.md): package/target matrix and source-backed public declarations.
- [Python API](reference/api-python.md): signatures read from `pyrs_mqtt.pyi`, with English explanations.
- [Glossary](reference/glossary.md): terms used across the documentation.
- [Localization](reference/localization.md): language precedence, unchanged machine output, and translation maintenance.
- Repository example inventory: `examples/README.md`, including prerequisites and validation scripts.

## Historical records

- [Release evidence](history/releases.md): dated validation records, artifact limits, and unverified conditions.
