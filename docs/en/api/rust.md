---
title: "Rust API"
description: "Rust API reference for mqtt-rs: crate matrix, source-backed public declarations, typed errors, and examples."
tags:
  - docs
status: new
---

## Rust API

Generate complete canonical Rustdoc with `cargo doc --workspace --no-deps`
(`target/doc/<target>/index.html`). The matrix identifies package names, library
targets, and roles; the declarations below are extracted from actual Rust definitions
at documentation build time. Private implementation details in a declaration do not
make them public APIs. Rustdoc remains the comprehensive member-level reference.

<a id="library-facades"></a>
### Library facades and compatibility

Each Rust library crate's crate root is its supported stable facade; all supported types,
traits, functions, constants, and errors are reachable from the crate-root path. Submodules are
private by default. Only documented advanced paths remain public:
`mqtt_broker::{ops,otlp,store,store_redb}` and
`mqtt_proto::{packet,properties,topic,reason,validate,error}`; every item in those modules is
also re-exported from the crate root. Former implementation paths such as
`mqtt_codec::decode`, `mqtt_session::session`, `mqtt_router::trie`, `mqtt_client::event`,
`mqtt_transport::uri`, `mqtt_broker::actor`, and `mqtt_proto::qos` are private; import supported
items from the crate root instead.

Each crate's `lib.rs` documents responsibilities, entry points, feature behavior (`std`/`no_std`
for `mqtt_proto` and `mqtt_session`; `redb-store` for `mqtt_broker`), and a compile-checked
quickstart:

- `mqtt_proto`: construct packets and validated topics, properties, QoS, and reason values.
- `mqtt_codec`: encode and decode frames, or adapt `MqttCodec` to Tokio.
- `mqtt_session`: drive `Session::handle` with events and injected `Instant`.
- `mqtt_router`: register subscriptions and match recipients.
- `mqtt_transport`: parse URIs and connect or listen.
- `mqtt_client`: configure, connect, and consume events.
- `mqtt_broker`: validate configuration, build shared state, and serve connections or operations.
- `mqtt_i18n`: resolve languages and format localizer messages.

All public enums across the eight library crates are marked `#[non_exhaustive]`. Downstream
matches must keep a wildcard arm, including matches on protocol values, events, results, and
errors; adding a variant is then a non-breaking change within the pre-1.0 policy. Public struct
literal construction and path renames remain pre-1.0 source-breaking changes that are recorded in
this guide.

### Package matrix

| Cargo package | Rust target | Role |
| --- | --- | --- |
| `rs-mqtt-proto` | `mqtt_proto` | Validated protocol values; zero I/O, `no_std + alloc` |
| `rs-mqtt-codec` | `mqtt_codec` | Framing and tokio-util Codec, no business logic |
| `rs-mqtt-session` | `mqtt_session` | Injected-time connection state machine, `no_std + alloc` |
| `rs-mqtt-router` | `mqtt_router` | Subscription Trie, retained index, shared matching |
| `rs-mqtt-transport` | `mqtt_transport` | TCP/TLS/WS byte streams and listeners |
| `rs-mqtt-broker` | `mqtt_broker` | Actors, registry, storage, authentication/ACL |
| `rs-mqtt-client` | `mqtt_client` | Reconnection, bounded offline buffering, events |
| `rs-mqtt-py-core` | `mqtt_py_core` | Internal pure Python-binding logic, not a separate Python API |
| `rs-mqtt-cli` | `mqtt` binary | broker/pub/sub/bench/config/auth-hash/completions; [CLI reference](../guides/cli.md) |
| `rs-mqtt-py` | `pyrs_mqtt` | PyO3 sync/asyncio bindings; [Python reference](python.md) |
| `rs-mqtt-i18n` | `mqtt_i18n` | Shared std-only embedded localization catalogs and immutable contexts |

### Python boundary

`Client` supports connect/publish/subscribe/subscribe_many/unsubscribe/disconnect,
Paho-style loop methods, callback setters, TLS, timeout/backoff, credentials, and
Will configuration. `AsyncClient` exposes native asyncio coroutines for
connect/publish/publish_properties/subscribe/subscribe_many/unsubscribe/disconnect;
configuration, callback accessors, properties, and `events()` remain synchronous.
`Events.next()` is awaitable and `Events` supports `async for`. One-shot helpers are
available as `pyrs_mqtt.publish.single/multiple`.
The authoritative signatures and every
member's paired description are in the [Python reference](python.md).

Build with `maturin build -m crates/mqtt-py/Cargo.toml`, then install the compatible
wheel with `uv pip install target/wheels/pyrs_mqtt-*.whl`.

### Examples

- Rust: `crates/mqtt-client/examples/{basic_pubsub,event_pump,mqtt31}.rs` and
  `crates/mqtt-broker/examples/{soak,retained_perf,enhanced_auth,external_auth}.rs`.
- Python: `examples/python/{sync_example,async_example,pub_sub_retain,pub_sub_lwt,pub_sub_shared,pub_sub_mqtt31,pub_sub_mqttv5,pub_sub_tls}.py`.
- Interop: `examples/interop_paho.py`, `examples/cli/quickstart.sh`, `examples/bench_mpub.sh`.
- Complete example inventory and prerequisites: repository `examples/README.md`.
- [Quick Start](../quick-start.md); each crate's `lib.rs` Rustdoc contains its quickstart and library contract.

### MQTT 5 enhanced authentication

The optional `Authenticator::begin_enhanced_auth` factory creates a broker
`EnhancedAuthSession` for the initial handshake. The client exports `EnhancedAuth`
and `AuthSession` with required `initial_data`, `respond` and `finish` methods.
Final verification precedes Session recovery and `Connected`; factories create new
state on every attempt. See the [authentication guide](../guides/auth-tls.md) for
wire checks, data limits, deadlines, cancellation and the runnable example.

`ClientConfig` gains `enhanced_auth: Option<EnhancedAuth>` (default `None`). Builder
and `..Default::default()` construction remain usable; complete struct literals
must add the field. MQTT 3.1/3.1.1 configurations reject enhanced authentication
before network access or factory invocation.

**Pre-1.0 source compatibility:** change overrides of
`Authenticator::auth_challenge(&self, identity: &Identity, data: &[u8])` from
`AuthResult` to `AuthReply`. Return `AuthReply { result, data: Bytes::new() }`
to preserve an empty reply. `Continue` carries a challenge and `Allow` carries
final data. The default rejects with empty data. Update exhaustive `ClientError`
matches for the five new `Reauthentication*` variants below.

`Client::reauthenticate(&self)` is async and returns `Result<(), ClientError>`.
Each exchange uses a fresh `AuthSession` and completes only after `finish` succeeds.

| Error | Effect |
| --- | --- |
| `ReauthenticationUnavailable`, `NotConnected`, `ReauthenticationInProgress` | Missing MQTT 5 configuration or enhanced auth, offline, or already exchanging. No packet is sent and the call leaves the connection unchanged. |
| `ReauthenticationTimeout` | The 10-second exchange deadline expired. |
| `ReauthenticationRejected { reason: ReasonCode }` | The broker sent DISCONNECT. |
| `ReauthenticationFailed` | A callback failed or returned more than 65,535 bytes. Details stay private. |
| `ProtocolViolation` | Unexpected AUTH, invalid reason, malformed data or missing/changed method. |

Exchange failures end the connection. Transport loss returns `NotConnected`;
shutdown can also return `ShuttingDown`. Dropping the future stops waiting only.

### Groups, external authenticators, and reload

`Identity` adds `groups: Vec<String>` (pre-1.0 source-compatible struct field change:
complete literals must add the field; groups are normalized by dropping empty names,
sorting, and deduplicating). `Authenticator::identity_groups(&Connect, &str) -> Vec<String>`
has a default empty implementation and runs after successful initial authentication;
`UserListAuth` fills it from optional auth-file `groups`. Reauthentication does not change
captured groups.

`BrokerSharedBuilder::listener_auth(listener_uri, Arc<dyn Authenticator>)` injects a
listener-scoped authenticator overriding configured/global auth; `.auth`/`.acl` inject
global policy. Unknown listener keys return `BrokerBuilderError::UnknownListener`.
Injected sources take precedence over config files, survive `BrokerShared::apply_reload`,
and count toward the library production-safety guard. `BrokerProtocolError` adds
`AclFileDuplicateGroup`, `AclFileInvalidGroupName`, `AuthFileInvalidGroup`,
`AuthFileInvalidUser`, and `AuthFileDuplicateUser`;
`BrokerConfigError` adds `OpsTlsMaterialPair`, `OpsAuthTokenFile`, and the `Otlp*` variants;
`BrokerError` adds `Ops(String)` and `Otlp(String)`. CLI validation/dependency-file hot reload
watches TOML and auth/ACL/TLS file contents in `crates/mqtt-cli/src/broker.rs`.

### Packet-size APIs and source compatibility

`Publish::encoded_len(version)` measures a complete PUBLISH;
`Properties::encoded_len(version)` includes the MQTT 5 property-length prefix and
returns zero for MQTT 3. Both are allocation-free. The codec exposes
`encoded_packet_len(&packet, version)` and `fit_optional_diagnostics(packet, version, max)`
using its serializer. The latter removes only permitted optional diagnostic properties.

`MqttCodec::new(version, max)` and `with_default_limit(version)` still configure
receive limits only. `set_outbound_max_packet_size(max)` configures the independent
writer limit; `outbound_max_packet_size()` reads it. Its default is `u32::MAX`.
Oversized encoding leaves the destination buffer unchanged.

`BrokerConfig.max_packet_size` configures the broker's own receive limit (default
1,048,576 bytes; zero is rejected before listeners bind), enforced on the initial
CONNECT/authentication frames and all subsequent MQTT packets and advertised in
MQTT 5 CONNACK. It remains independent of the peer CONNECT limit used for broker
outbound writes.

`SessionConfig` adds `max_packet_size: u32` (outbound, default `u32::MAX`) and
`protocol_version: ProtocolVersion` (default V5). Complete struct literals must add
both fields; MQTT 3 Session users must select the matching version. The
`max_packet_size(max)` builder and `Session::validate_outbound(&message)` support
admission before state changes. Both connection Actors set the version and peer limit.

`CodecError::PacketTooLarge` changes from `{ max }` to `{ size: usize, max: u32 }`;
`SessionError` and `ClientError` add the same variant. Downstream exhaustive enum
matches and field patterns may require updates. CLI and Python render localized
diagnostics through their existing error/exception paths. See
[limits and reconnect behavior](../explanation/architecture.md#backpressure-and-limits).

### Operations HTTP API, management API, and native OTLP

`BrokerConfig` adds `ops_listen: Option<SocketAddr>` (default `None`; TOML `ops_listen`;
CLI `--ops-listen`), `ops_auth_token_file`, `ops_tls_cert`, and `ops_tls_key` (CLI
`--ops-auth-token-file`, `--ops-tls-cert`, `--ops-tls-key`), plus `otlp: Option<OtlpConfig>`
(TOML `[otlp]`). Invalid addresses/pairs, OTLP endpoint/header/CA errors, and unsafe
`--production` configurations fail before MQTT listeners start. Ops TLS/token material and
OTLP config are startup-only.

`mqtt_broker::serve(listener, shared, recorder)` preserves the plaintext/no-token
compatibility entry point (management disabled). `mqtt_broker::serve_with_options(listener, shared,
recorder, OpsOptions)` supports a bearer token and validated TLS via `OpsTlsConfig`
(`from_paths`/`from_pem`, redacted Debug; `OpsOptions` Debug hides token). The `ops` module remains
the documented advanced path for the same entry points. With a token every
path requires constant-time `Authorization: Bearer`; without one `/api/v1/*` returns 403
`management_disabled`. Authenticated routes are `GET/HEAD /api/v1/clients`, `DELETE
/api/v1/clients/{id}`, `GET/HEAD /api/v1/sessions`, `DELETE /api/v1/sessions/{id}`,
`GET/HEAD /api/v1/retained`, and `DELETE /api/v1/retained?topic=...`, using strict `limit`/
`offset` pagination and stable JSON error codes. Management uses off-thread session reads and
an admission lease for offline-session deletion; payloads are omitted from retained metadata.
`RetainedStore::list()` enumerates all retained messages including `$` topics.
`mqtt_broker::load_auth_token_file` validates token files without echoing contents.
`/metrics` still renders Prometheus text and `/healthz`/`/readyz` keep their 200/503 contract.

`mqtt_broker::PreparedOtlp::prepare(&OtlpConfig)` validates runtime CA/TLS material;
`start(shared, recorder)` launches bounded OTLP/HTTP protobuf export for metrics/logs/traces,
registers the global `capture_layer()` tracing capture target, and returns `OtlpRuntime` whose
`shutdown()` flushes within a bounded timeout. Metrics snapshot recorded `mqtt_*` and live
`$SYS` values preserving labels; logs/spans are sanitized and queues are bounded. `OtlpConfig`
`Debug` redacts header values and embedded endpoint credentials. `OtlpConfig` and the root-level OTLP items (`PreparedOtlp`, `OtlpRuntime`, `capture_layer`,
`OtlpLayer`) are re-exported from `mqtt_broker`; the `otlp` module remains the documented advanced
path. Rustdoc has member details. The manual `crates/mqtt-broker/examples/external_auth.rs` example demonstrates
injected external authentication and group ACLs.

`SnapshotRecorder::snapshot()` is keyed by canonical series identifiers containing sorted
labels (`name{label="value",...}`), so series that differ only by labels stay distinct.
The operations endpoint escapes label values, groups counters, gauges, and summary-style
histograms with `# TYPE`, and sorts output deterministically.

### Typed error details and source compatibility

Library errors use `thiserror` for typed variants and original `source()` chains.
CLI command failures use a separate, safe `miette` presentation object; runtime
events use structured `tracing`. Library `Display` remains deterministic English.
CLI/Python adapters translate known variants and sanitize dynamic display values
and causes without changing the stored Rust errors. OS/dependency wording remains
opaque; authentication/ACL and enhanced-auth callback failures remain generic.

This pre-1.0 change intentionally refines public Rust error payloads:

- `ClientError::Connect` takes `ClientConnectError` (typed transport or `Opaque`),
  and `ClientError::Codec` takes `ClientCodecError` (typed codec/session or `Opaque`).
  Conversions retain the established packet-size, I/O, and protocol categories.
- Broker protocol, store, builder, auth-file, and ACL-file details use typed
  payloads; broker transport wraps `TransportError`. Backend/file/JSON failures
  retain their original sources.
- `TransportError::TlsConfig` takes `TlsConfigError`; `TlsMaterial` retains the
  dependency source instead of a pre-rendered string.

Downstream constructors and exhaustive matches must use these payloads. Inspect
variants/sources rather than matching `Display`. CLI exit codes, Python exception
classes, MQTT data/reason codes, persistence semantics, and `no_std` core support
remain unchanged. `mqtt_i18n::sanitize_diagnostic` is a presentation helper, not
a mutation of the source chain or application data.

### Documented public declarations

The inventory independently checks project-owned crate-root declarations and re-exports for paired descriptions.
Error variants have paired explanations. Standard Rust `Display` remains
deterministic English; presentation adapters supply localized diagnostics.

<!-- API:RUST -->
