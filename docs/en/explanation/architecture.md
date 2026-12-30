---
title: "Architecture"
description: "Dependency graph, purity boundaries, connection actors, pluggable storage, backpressure, observability, and extension points."
tags:
  - docs
status: new
---

## Architecture :lucide-network:

> Protocol types, codec, session, and routing are independent components.
> Broker/client engines orchestrate them; transports provide byte streams.

Throughput and delivery model (routing-independent, terminated at the broker):

$$
\text{fanout} = \frac{\text{delivered}}{\text{published}} \qquad
\text{expected\_delivered} = \text{published} \times \text{fanout}
$$

`fanout` is delivery targets per message and `published` is publication count;
see the [benchmark report](../performance/report.md).

### Acyclic dependency graph :lucide-sitemap:

The diagram uses source component names. Cargo packages are `rs-mqtt-*`; library
targets retain names such as `mqtt_proto`, the executable is `mqtt`, and the Python
module is `pyrs_mqtt`. Arrows point from dependency to consumer, excluding test dependencies.

```mermaid
graph LR
    proto(mqtt-proto) --> codec(mqtt-codec)
    proto --> session(mqtt-session)
    proto --> router(mqtt-router)
    proto --> broker(mqtt-broker)
    proto --> client(mqtt-client)
    proto --> cli(mqtt-cli)
    proto --> pycore(mqtt-py-core)
    proto --> pyr(mqtt-py)
    codec --> broker
    codec --> client
    session --> broker
    session --> client
    router --> broker
    transport(mqtt-transport) --> broker
    transport --> client
    transport --> cli
    transport --> pyr
    broker --> cli
    client --> cli
    client --> pyr
    pycore --> pyr
    i18n(mqtt-i18n) --> cli
    i18n --> pyr
```

### Purity boundaries

| Component | Purity | Reason |
| --- | --- | --- |
| `mqtt-proto` | Value types and validation; no I/O, Tokio, or ambient clock | Shared protocol model for codec/session/router |
| `mqtt-session` | Event-in/action-out state machine; injected `now: Instant` | Deterministic tests with injected time |
| `mqtt-router` | Trie, retained index, shared matching; no channels/network | Broker executes matching results |
| `mqtt-codec` | Framing (`tokio-util` Codec), no business logic | Coalesced/partial packets and variable-integer boundaries |

`rs-mqtt-i18n` is a std-only presentation component. Immutable localization
contexts format embedded catalogs for CLI/Python. Domain errors and `no_std`
state machines do not depend on ambient language state.

### Engineering structure and design patterns

The eight library crates expose a crate-root facade and keep only services with
independent call value public (`mqtt_proto::{error,packet,properties,reason,topic,validate}`,
`mqtt_broker::{ops,otlp,store,store_redb}`). Internal dependency direction follows the
layering above: `mqtt_proto` and `mqtt_i18n` are foundations; `mqtt_codec`, `mqtt_session`,
`mqtt_router`, and `mqtt_transport` depend only on `mqtt_proto`; `mqtt_client` composes the
protocol, codec, session, and transport crates; `mqtt_broker` additionally composes the
router; CLI and Python crates are adapters that consume libraries without reverse edges.

Large implementation modules are split by responsibility while preserving their
crate-internal interfaces and behavior:

- `mqtt-client` persistence separates its facade and aggregate types (`persistence/mod.rs`),
  exclusive ownership and atomic file replacement (`persistence/file.rs`), versioned binary
  codec (`persistence/format/{encode,decode,reader}.rs`), and transactional state mutations
  (`persistence/state/{mod,exchanges}.rs`).
- `mqtt-broker` configuration separates value types, `BrokerConfig`, OTLP settings and
  validation, typed errors, and cross-field validation under `config/`; operations separate
  HTTP parsing/serialization from dispatch (`ops/http/{request,response}.rs`) and management
  routing/query parsing from resource handlers
  (`ops/management/{query,handlers}.rs`); OTLP separates capture fields/layer/conversion
  (`otlp/capture/`) and metric points/requests/signals (`otlp/encode/`).
- `mqtt-py` keeps separate blocking and coroutine adapters while sharing QoS validation,
  filter validation, command construction, and subscription callback notification in
  `command/helpers.rs`.
- `mqtt-broker` publication batching separates the durable plan (`store/publication.rs`),
  single redb transaction execution (`store_redb/publication.rs`), recipient planning
  (`actor/routing/plan.rs`), and action-phase staging (`actor/actions/atomic.rs`).

The refactoring follows SRP and DRY through cohesive module boundaries, KISS/YAGNI by not
adding single-implementation traits, and existing Facade, Adapter, Repository, Guard/RAII,
Strategy, Builder, Decorator, and Command seams at their natural boundaries. The Rust library
architecture rules used as a reference are adopted where compatible: facade exports,
`pub(crate)` internals, minimal dependencies and feature gates, enum states, typed
`thiserror` library errors (no `anyhow`/`eyre` in libraries), rustdoc and doctest examples,
complete manifest metadata (`categories`/`keywords`), MSRV CI, module-local unit tests,
property tests on established pure cores, and zero clippy warnings. Project-specific
boundaries take precedence: pre-1.0 source compatibility without a major version bump or
release-oriented semantic-version gate (no crates.io publication), existing zero-copy public
API types such as `bytes::Bytes` remain unchanged, no typestate or `prelude` module is added
in this round, and `no_std` scope remains `mqtt_proto`/`mqtt_session`.

Run the repeatable architecture guard independently or through CI and the pre-commit hook:

```bash
uv run --no-project python scripts/check_architecture.py
```

It verifies the public module whitelist, acyclic internal dependency direction, the eight
library crates' `#![forbid(unsafe_code)]`/`#![warn(missing_docs)]`/`readme.workspace`
standards, and complete manifest metadata for every workspace crate; its unit tests cover
violation fixtures.

### Connection actors

Each connection actor polls inbound packets and a **bounded** delivery channel
(default 1024 entries). Shutdown and takeover use a separate control signal.

- Handshake: buffer the first CONNECT → `probe_connect_version` reads the embedded
  level → rebuild the codec for that version. A v5 CONNECT includes Properties,
  so one preselected codec cannot decode every version safely.
- Auth/ACL: `Authenticator`/`Acl` decide after CONNECT. Builder defaults allow all
  for development; production must explicitly configure authentication/authorization.
- Initial enhanced authentication: the optional `begin_enhanced_auth` factory gives
  admission its own `EnhancedAuthSession`. The handshake driver validates MQTT
  method/direction/order and transports `AuthReply` challenge/final bytes before
  identity checks, leases, takeover or Session restoration. One `connect_timeout`
  and shutdown cancellation cover admission. Without an exchange, `authenticate`
  retains its existing behavior. ACL principals still come from CONNECT username.
- Client authentication: `EnhancedAuth` creates a fresh `AuthSession` per attempt.
  `initial_data`/`respond`/`finish` own the algorithm; the handshake owns wire checks
  and one 10-second CONNECT/AUTH/CONNACK deadline. Final verification precedes
  delivery Session reconciliation, `Connected` and replay. Cancellation/failure
  drops the algorithm without consuming the previous delivery Session.
- Reauthentication: the connection actor retains its CONNECT Authentication Method
  and a ready/challenged phase. A successful CONNACK confirms the original method.
  It validates AUTH method, direction and order before
  calling `auth_challenge`. `AuthReply.data` carries the next challenge or final proof
  alongside the original method. Rejection discards the data. Rust and Python share
  one client engine: each exchange gets a new `AuthSession` and a single 10-second
  deadline. Cancelling a waiter leaves the exchange running. Python factories and
  callbacks run synchronously on the engine thread and must avoid client re-entry.
  Normal packet flow continues during reauthentication. Method and phase are never
  persisted in a Session and are rebuilt on reconnect.
- Takeover: a new connection with the same client ID closes the old one with v5
  reason 0x8E (Session Taken Over), then waits for its storage and Will cleanup.
  The registry retains that instance until cleanup completes.
- Outbound: persistent subscribers' QoS 1/2 deliveries enter the bounded message
  store before publisher acknowledgment, including while online. Channel entries
  only wake replay; atomic promotion transfers ownership to the outbound exchange.
  Other deliveries use the bounded channel. Policies are `drop_new`, `drop_old`,
  and **`disconnect` (default)**; the stored queue evicts the oldest under `drop_old`.
- Slow consumers: full queues disconnect/count according to policy via `slow_consumer_disconnects`.

### Pluggable storage

`SessionStore`, `MessageStore`, and `RetainedStore` default to memory; optional
`redb-store` enables redb persistence. With the built-in redb store set active and
unreplaced, an action phase commits its durable effects in one transaction before
dependent protocol output: retained updates, persistent/offline recipient queue writes,
and inbound/outbound exchange records. QoS 1 commits its inbound journal and clear in
that transaction before PUBACK; QoS 2 persists before PUBREC and commits delivery,
retained update, recipient queues and inbound clearing together before PUBCOMP.
Per-recipient queue quota refusal drops only that recipient; a required retained quota
refusal rolls the whole phase back, while a Will skips only the retained write. Memory
stores and custom or replaced store handles keep sequential per-call semantics.
The built-in redb retained store tracks entry and charged-byte usage in transactional
metadata instead of scanning every retained record per quota check; legacy data
backfills on open or first write, direct retained table writes invalidate the cache,
and `matching`/`list` still scan all records. Retained reads validate encoded records
through a borrowed payload view, so quota, expiry, usage and unmatched matching paths
copy payload bytes only for returned messages.
The built-in redb message store keeps each offline queue entry in its own row with
per-client metadata (next sequence, count, charged bytes); enqueue, promote and purge
touch only changed entries, and legacy single-blob queues migrate lazily on the next
write or purge. Replay snapshots up to the active send window (at most 64) front
entries through the bounded off-thread boundary and commits expired or oversized
discards together with all promoted outbound exchanges in one transaction before
emitting PUBLISH; memory and custom or replaced stores keep sequential per-entry
replay. Expiry sweeps batch up to 64 expired retained entries or offline client
queues per write transaction, rechecking candidates inside the transaction so
replacements and concurrent queue updates survive, and skip committing batches that
removed nothing. Multi-filter SUBSCRIBE snapshots the route set once before
retained delivery, and retained delivery handles up to 64 matched messages per
action batch so the built-in redb backend commits that batch's outbound exchanges
together before sending its PUBLISH frames. Bulk exchange cleanup removes selected
outbound packet IDs or all inbound/outbound rows for a client in one built-in redb
transaction and skips commits when nothing was removed.
The built-in redb tables use a borrowed-slice value wrapper that preserves the legacy
`Vec<u8>` type name and on-disk encoding, so reads decode values in place without
reconstructing an owned value copy.

Both shared-state factories use one Auth/ACL and RoundRobin router assembly path.
`default_shared` always uses memory; only `shared_with_backend` selects
`store_backend`. The builder wraps each store for observation and restores
sessions once. Storage and security-configuration failures return before binding
listeners.

Custom `MessageStore` implementations must explicitly implement `put_outbound_state`
and `list_outbound_state`, preserving all `StoredOutbound` fields: `publish`, `phase`,
and `sequence`. These methods have no default implementation. The PUBLISH-only
`put_outbound` and `list_outbound` methods remain available, but cannot preserve a
QoS 2 exchange awaiting PUBCOMP or its original send order. Existing custom backends
must add both state methods; the built-in memory and redb backends already implement
them. redb continues to read legacy PUBLISH-only records using their original
compatibility rules.

### Backpressure and limits

The broker's receive limit is `BrokerConfig.max_packet_size` (default 1 MiB =
1,048,576 bytes; TOML `max_packet_size`; CLI `--max-packet-size`), enforced on every
received MQTT packet including the initial CONNECT and enhanced-authentication frames
and advertised in MQTT 5 CONNACK. Zero is rejected by configuration validation before
listeners bind. Clients configure `ClientConfig.max_packet_size`, enforced by the
receive codec in every protocol version and advertised in MQTT 5 CONNECT. A zero
client setting fails before transport connection. The two directions are independent:
CONNECT limits broker sends, while CONNACK limits client sends. An absent peer Maximum
Packet Size defaults to `u32::MAX`, subject to MQTT's maximum Remaining Length; zero
is invalid.

Limits count the complete control packet, including the fixed header, Remaining
Length prefix, topic, packet ID, properties and payload. An exact fit is allowed.
Session validates PUBLISH before acquiring IDs, quota, byte budget or aliases;
the codec checks every final encoded frame before appending any output. Automatic
Topic Alias metadata is omitted when its overhead would exceed the peer limit.
New online client PUBLISH, SUBSCRIBE and UNSUBSCRIBE requests that do not fit
return `ClientError::PacketTooLarge { size, max }` locally, leaving the connection usable.

Previously accepted client messages retain their order, IDs and bounded storage
across a smaller reconnect limit. A blocked PUBLISH prevents later publications
from overtaking it; a fitting independent PUBREL can still complete. Messages can
wait until a compatible connection or application shutdown. There is no new
cancellation or local-discard API.

The broker discards oversized live and retained deliveries per recipient, leaving
retained storage and other recipients intact. Connected-recipient size checks run
before queue admission, so an oversized delivery neither disconnects a slow consumer
nor evicts a fitting queued message under DropOld. Live `$SYS` updates use the same
recipient-size check before entering the online queue. It atomically discards an oversized
offline head before advancing, and clears oversized restored PUBLISH records before
replay. An exchange awaiting PUBCOMP retains its PUBREL. Storage cleanup failure
closes that connection without advancing to later messages. Shared subscriptions
keep their existing recipient selection; size rejection does not select a substitute.

Diagnostic controls may lose optional Reason String and User Property fields to
fit, preserving reason codes, acknowledgment entries and authentication method/data.
If the mandatory response still cannot fit, the connection closes. PUBLISH content
is never trimmed. An oversized received frame triggers a fitting MQTT 5
`DISCONNECT(PacketTooLarge)` before closure; if that response cannot fit, closure
is silent. MQTT 3 receive violations continue to close without that response.
Normal MQTT 5 DISCONNECT with no properties uses its two-byte form, so a peer limit
of two bytes still permits graceful shutdown and suppression of the client's Will.

Other defaults:
topic depth ≤64, ≤1024 subscriptions
per session, Receive Maximum 64, outbound queue 1024, offline queue 10000 entries /
64MiB. Each Session holds at most 10,000 outbound QoS exchanges / 64MiB until
completion; this budget is independent of the delivery channel and Receive Maximum.
The delivery channel also has a 64MiB data-byte budget. Both include topic and
dynamic property values, excluding allocator overhead and spare capacity.

`BrokerConfig` exposes `max_clients`, `max_pending_connections`, `outbound_queue`,
`max_outbound_entries`, `outbound_queue_max_bytes`,
`offline_queue_max_entries/bytes`, `overflow_policy`, `connect_timeout`,
`receive_maximum`, `topic_alias_max`, `max_subscriptions`, `expiry_sweep_interval`,
`retained_max_entries/bytes` (retained-topic budget; 0 disables that dimension),
`will_outbox_max_entries/bytes`, worker and publish-rate-limit fields, plus
authentication, TLS, and storage settings. See
[configuration files](../guides/configuration.md) for the complete field list and defaults.

Up to 128 transport/MQTT handshakes share a ten-second accept-to-admission budget.
Active capacity is acquired after authentication; an authorized takeover can
replace its previous connection at capacity. Listener shutdown stops admission
and waits for owned connection tasks. Per-connection budgets multiply by
`max_clients`; offline sessions have separate budgets and expiry. These limits
do not constitute a global process RSS ceiling.

### Client engine

The private engine modules separate the public handle, staged commands,
CONNECT negotiation, online connection loop, action execution, and reconnect
backoff. `mqtt_client::Client` remains the public entry point. Session owns
protocol state; the engine owns I/O and scheduling.

`Client::connect(config)` starts a driver in the caller's Tokio runtime and returns
a handle plus event receiver. It does not guarantee a completed handshake;
wait for `ClientEvent::Connected`. Reconnection uses exponential backoff, jitter,
and a configurable cap. Offline buffers are bounded. Events include `Message`,
`Connected`, `Disconnected`, and `Published`; inflight replay sets DUP=1.
Online ClientConfig budgets default to 10,000 held QoS publications / 64MiB;
overflow returns an error before acceptance. Offline replay waits for Session
capacity before ownership moves. Command staging holds at most 256 entries, with
an independent `outbound_queue_max_bytes` budget; byte overflow returns
`OutboundQueueFull` before enqueue, including during the initial handshake.
`EventReceiver` replaces the raw Tokio receiver and offers `recv`, `try_recv`,
`close`, `len`, `is_empty`, and `is_closed`. Its queue holds at most 256 entries /
64MiB, charging messages and publication-completion events until receipt or drop.
When the queue fills, the driver waits for space before completing delivery.
This can delay the inbound QoS 1 PUBACK and the next socket read. Drain events
concurrently with commands that depend on incoming packets.
An event larger than the whole budget stops the driver.
Application-owned events after receipt are outside this queue budget.
Closing or dropping the receiver opts out of future events while leaving the client usable.
Outbound PUBLISH, SUBSCRIBE, and UNSUBSCRIBE share a Session's nonzero Packet ID
namespace; incoming exchanges are independent. Only the matching SUBACK or
UNSUBACK releases a control identifier. Cancelling or timing out an application
waiter does not release its outstanding request. Identifier exhaustion rejects
new control requests and queues accepted publications; a control ACK resumes the
queue. Reconnection clears controls while retaining publication recovery state.
Subscribe and unsubscribe wait up to ten seconds for their matching successful
SUBACK and UNSUBACK, respectively. Rejection, a malformed reason count, timeout,
or connection loss returns an error. MQTT 5 No Subscription Existed is a successful
unsubscribe result; MQTT 3 UNSUBACK has no reason entries. Established-connection
sends update outbound activity only after success. Unsubscribe write or flush
failures return the transport error and end the connection for reconnection.
Explicit shutdown bypasses the command queue,
writes DISCONNECT for every supported protocol version, and awaits driver exit.
Python owns its Tokio runtime on a dedicated background thread; see
[Python waiting and callback limits](../api/python.md#connection-and-waiting-semantics).

Both Python facades own a `ConnectionOptions` value that applies protocol,
credentials, Will, MQTT 5 capabilities, reconnect delays, and TLS settings through
one mapping to `ClientConfig`. The blocking facade separately owns its URI,
client ID, and keep alive. Its read-only capability properties retain `None`
until a value is supplied; engine defaults are applied only when connecting.

MQTT 5 Server Keep Alive in CONNACK overrides the requested heartbeat interval,
including zero to disable it. Topic Alias limits are directional: CONNECT bounds
broker-to-client aliases and CONNACK bounds client-to-broker aliases; omission
means zero. `SessionConfig.topic_alias_max` limits outbound aliases to the peer's
advertised receive maximum; `inbound_topic_alias_max` is the local receive limit.
Inbound aliases are resolved
and removed before application delivery or storage, and both maps reset on reconnect.

`mqtt_proto::ServerCapabilities` is the single model for CONNACK Maximum QoS,
Retain Available, Wildcard Subscription Available, Subscription Identifier Available,
and Shared Subscription Available. Each connection replaces the Session snapshot;
omitted properties restore QoS 2 and feature availability. New unsupported commands
return `ClientError::UnsupportedByServer` before a packet or control identifier is
allocated, leaving the connection usable. Maximum QoS limits PUBLISH only;
UNSUBSCRIBE remains available. MQTT 5 subscription identifiers are validated and
encoded in SUBSCRIBE properties.

If reconnect lowers publish capabilities, previously accepted QoS 1/2 messages
retain their original semantics, order, byte charges and unresolved packet IDs.
Incompatible PUBLISH replay waits for a later compatible connection, including
messages still in the bounded offline or Session queues. A blocked head prevents
later queued messages from overtaking it and may keep capacity occupied indefinitely;
it does not trigger reconnect or a successful completion event. QoS 2 exchanges
already awaiting PUBCOMP may still send PUBREL and finish.

URI userinfo is percent-decoded as UTF-8 (`+` stays literal); invalid UTF-8 is
rejected. If either explicit `ClientConfig.username` or `password` is set, that
explicit pair replaces URI credentials as a whole. WS/WSS requests preserve the
encoded path and query, including parameter order, and omit userinfo from the HTTP URL.

Transport internals separate client connection, listener binding, TLS material,
WebSocket negotiation, and byte-stream adaptation. Their public types and
functions remain exported from `mqtt_transport`. WebSocket servers select `mqtt`
from offered subprotocol lists, including repeated headers, and return HTTP 400
when absent. Clients require the server to select `mqtt`. Reads skip empty binary
frames, reject text messages, and immediately complete an empty read buffer;
writes accept bytes only after the underlying sink is ready.

### Observability

Tracing creates per-connection `mqtt.connection` spans (`client_id`, `remote`) and
`ops.request` spans (`method`, `path`); payloads and credentials are not logged by
default. Broker metrics use the `mqtt_` prefix:

- `mqtt_publish_recv_total{qos}` counts application messages after publish ACL
  acceptance, including Wills. QoS 2 reaches this boundary at PUBREL; duplicate
  protocol packets do not count twice. Acceptance does not promise every subscriber received it.
- `mqtt_publish_enqueued_total` and `mqtt_offline_enqueued_total` count successful
  data-channel and message-store queue admissions, respectively. The latter also
  counts persistent subscribers' online QoS 1/2 deliveries; wake markers do not count.
- `mqtt_publish_sent_total{qos}` counts PUBLISH packets only after a successful
  transport write/flush, including retained, offline, system-topic and reconnect
  deliveries. This is not proof of peer receipt. `mqtt_publish_acknowledged_total`
  counts completed successful QoS 1/2 exchanges once; `mqtt_publish_rejected_total`
  counts peer rejection. QoS 0 has no acknowledgment counter.
- `mqtt_packet_too_large_dropped_total` counts local size discards per recipient,
  after successful cleanup for durable entries. They do not count as successful
  sends, acknowledgments or peer rejections.
- `mqtt_bytes_total{direction}` uses `received`/`sent` and counts payload bytes at
  the acceptance/write boundaries; it excludes MQTT headers and transport framing.
  The `$SYS` received/sent message and byte counters use these same boundaries.
- `mqtt_dropped_outbound_total` counts data-channel admission refusals;
  `mqtt_offline_dropped_total` counts rejected stored-queue arrivals, including
  persistent online deliveries. Store calls that
  return errors increment `mqtt_store_errors_total{store,operation}` once per
  interface call; built-in redb batch failures count once at the batch boundary with
  `operation="publication_batch"`. Neither refusal nor storage failure implies a
  successful write or ACK.
- `mqtt_queue_depth` / `mqtt_queue_bytes` measure held online-channel entries/data;
  `mqtt_session_queue_depth` / `mqtt_session_buffered_bytes` measure active Session
  waiting entries/held outbound data. `mqtt_inflight` includes active inbound and
  outbound QoS exchanges. These gauges release charges on dequeue/drop/connection exit.
- `mqtt_active_connections` reflects the connection registry;
  `mqtt_persistent_sessions` is the most recent successful store-enumeration snapshot,
  refreshed at startup and expiry sweeps, including expired records until deletion.
  `mqtt_route_match_duration_seconds` records histogram observations.
  `mqtt_slow_consumer_disconnects` counts the first overflow disconnect request per connection.
  At debug level (`mqtt broker -v`), that request logs `client_id`, `unix_ms`, `reason_code`
  (151, Quota Exceeded) and `refusal` (`full`, `byte_limit` or `offline_queue`).
  `depth` and `capacity` sample the online channel when logging. Concurrent draining can change the depth.
  `mqtt_outbound_refusals_total` distinguishes `full`, `byte_limit` and `closed` by `reason`.
  `mqtt_protocol_errors_total` counts malformed frames and state-machine protocol closures.

Metrics assume one broker per recorder. Store snapshots can lag one sweep interval;
live gauges exclude disconnected durable exchanges. Offline eviction/expiry have
separate storage behavior and are not inferred from the online refusal counter.

The optional operations endpoint is configured with `BrokerConfig.ops_listen`
(TOML `ops_listen`) or `--ops-listen <ADDR>` and is disabled by default.
`mqtt_broker::ops::serve` keeps the compatibility plaintext/no-token entry point (management
disabled); `ops::serve_with_options` accepts `OpsOptions` for a bearer token and/or validated
HTTPS material (`OpsTlsConfig`, redacted Debug). The service is bounded HTTP/1.1 (8 KiB header
limit, 5-second per-connection/TLS-handshake deadline, at most 64 concurrent connections).
When a token is configured, every path requires `Authorization: Bearer <token>` with
constant-time comparison and returns JSON `401` plus `WWW-Authenticate: Bearer` on failure;
without a token `/api/v1/*` returns JSON `403 management_disabled`. Token/Authorization values
are never logged.

Without authentication, `GET/HEAD /metrics` returns Prometheus text
(`text/plain; version=0.0.4; charset=utf-8`) with recorded `mqtt_*` series grouped by `# TYPE`
(counters, gauges, histograms as summaries with `_count`/`_sum`) plus `$SYS` samples:
`mqtt_sys_connections` (gauge), `mqtt_sys_messages_received_total`,
`mqtt_sys_messages_sent_total`, `mqtt_sys_bytes_received_total`, and
`mqtt_sys_bytes_sent_total`. `GET/HEAD /healthz` returns 200 `ok`; `/readyz` returns 200 while
running or 503 after `BrokerShared::request_shutdown()`. Baseline unknown paths return 404,
unsupported methods 405 with `Allow`, malformed requests 400, with `Content-Length` and
`Connection: close`.

Authenticated `/api/v1` routes return JSON envelopes with strict `limit` (1..=1000, default
100) and `offset` pagination: `/clients` lists active connections (sorted by `client_id`) and
`DELETE /clients/{id}` sends MQTT 5 `0x98 AdministrativeAction`; `/sessions` enumerates stored
sessions through off-thread storage reads and `DELETE /sessions/{id}` removes only offline
sessions under an admission lease (`409 session_online` while active), clearing stored session,
offline queue, exchanges, and routes; `/retained` lists metadata without payloads and
`DELETE /retained?topic=...` removes one retained topic and releases quota. Errors use stable
JSON codes (400/401/403/404/405/409/500).

Native OTLP export is configured by `BrokerConfig.otlp` (`[otlp]`, disabled by default):
`mqtt_broker::otlp::PreparedOtlp` validates HTTPS CA material and connection setup before
listeners bind; `start` spawns the background export loop, registers the global tracing capture
layer (`capture_layer`), and returns an `OtlpRuntime` whose bounded shutdown flushes queued
logs/traces. The loop snapshots `SnapshotRecorder` plus live `$SYS` counters and POSTs OTLP
protobuf (`application/x-protobuf`) to `<endpoint>/v1/metrics`, `/v1/logs`, `/v1/traces` with
configured headers and timeout. Metrics preserve labels and cumulative counters; logs map
sanitized tracing events; traces export connection/ops spans. Export queues are bounded
(2048 records each), failures are logged without credentials and retried next interval, and
do not block MQTT or health endpoints. Enabling OTLP metrics installs the metrics recorder
without requiring `--metrics`/`--ops-listen`; `[otlp]` and ops settings are startup-only.

### Extension points

- Clustering/cross-node routing/rules: `Router`'s `Recipient` abstraction and storage traits.
- QUIC: reserved transport extension point; not implemented.
- WS/WSS listeners: `Listener` and MQTT subprotocol validation exist; authentication follows broker configuration.
- Authentication files: `Authenticator`/`Acl`; auth files may carry `groups`, custom
  authenticators can supply groups through `identity_groups`, and ACL files define merged
  principal/group rules with deny precedence and fail-closed validation. `BrokerSharedBuilder`
  supports global `.auth`/`.acl` and per-listener `.listener_auth` injection that survives
  `apply_reload`; unknown listener keys fail build. The safety guard recognizes injected
  sources and requires explicit auth plus TLS or loopback. The default listener set is loopback
  (`mqtt://127.0.0.1:1883`), and `accept_loop`/`accept_loop_tls` refuse non-production-safe
  configurations with `BrokerError::UnsafeListener` unless
  `BrokerConfig::allow_insecure_listener` is set for local development.
- Security reload: `BrokerShared::apply_reload` validates and prepares global/listener auth,
  ACL, and TLS material atomically; the CLI watches TOML and dependency-file contents and keeps
  the previous policy/acceptor on any failure. Changes to listener bindings or any startup-only
  setting (limits, protocol capabilities, storage, workers, rate limits, operations, OTLP) are
  rejected. Existing connections keep captured policy.
- Native OTLP/HTTP/Rust tracing: `otlp::capture_layer()` feeds the process-global runtime;
  `PreparedOtlp`/`OtlpRuntime` own bounded export and shutdown.
- Management HTTP: `ops::serve_with_options` with `OpsOptions`/`OpsTlsConfig` exposes JSON
  management routes; `RetainedStore::list()` supports metadata enumeration including `$` topics.
