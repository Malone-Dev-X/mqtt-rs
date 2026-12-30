# Changelog

## 0.1.0 — release candidate

This is the first release candidate; no public release tag has been created.

### MQTT 5 enhanced authentication

- **Pre-1.0 source break:** `Authenticator::auth_challenge` now returns `AuthReply`
  instead of `AuthResult` to carry challenges and final proofs. Exhaustive matches
  must handle five new `ClientError` variants. See the [Rust migration notes](docs/en/api/rust.md).
- Rust and Python clients can initiate `reauthenticate()` with a 10-second deadline.
  Python `Client` and `AsyncClient` accept a session factory via `set_enhanced_auth`.

### Localized diagnostics and error causes

- Localize known CLI/Python errors by typed Rust variants, including nested
  codec/session/transport, TLS, and broker details, without matching English text.
- Preserve original OS/dependency source chains internally. Sanitize dynamic
  diagnostic values, displayed causes, and CLI structured log fields: redact URI
  userinfo, authorization, password, token, secret, and API-key values.
- Keep authentication/ACL and enhanced-auth callback failures generic. CLI exit
  codes, Python exception classes and cause order, MQTT data/reason codes,
  persistence semantics, and `no_std` core support remain unchanged.
- **Rust source compatibility:** `ClientError::Connect`/`Codec` now take nested
  typed detail enums; broker error payloads and TLS configuration/material errors
  retain typed reasons or original sources. Downstream constructors and exhaustive
  matches must migrate to these pre-1.0 error shapes.

### Included

- Rust MQTT protocol types, frame codec, session state machine, subscription
  router, TCP/TLS/WebSocket transports, broker and client engine.
- The `mqtt` CLI: broker, publish, subscribe, benchmarking, configuration and
  shell completion commands.
- The `pyrs-mqtt` Python distribution with `Client`, `AsyncClient`, callbacks,
  message events, TLS/mTLS, publish helpers and type stubs.
- MQTT 3.1, 3.1.1 and 5.0 selection, including `"3.1"`/`"3"` for legacy
  `MQIsdp/3`, `"3.1.1"`/`"4"` for `MQTT/4` and `"5.0"`/`"5"` for `MQTT/5`.

### Subscription correctness

- `subscribe()` and `subscribe_with_options()` wait for a matching successful
  SUBACK instead of returning after writing SUBSCRIBE to the connection.
- Concurrent subscriptions complete according to their own packet IDs.
  Broker rejection, connection loss and a missing SUBACK return errors;
  the acknowledgement wait limit is 10 seconds.
- Python event pumps continue consuming messages while a subscription waits
  for SUBACK, including more than 256 retained messages arriving first.
- Python subscription callbacks run after successful confirmation only.
- Validate MQTT 5 subscription identifiers and encode them in SUBSCRIBE properties.
- Preserve Python subscription-identifier conversion errors for dictionaries and
  option objects instead of silently removing invalid values; `None` remains absent.
- `unsubscribe()` waits up to ten seconds for its matching successful UNSUBACK
  in Rust and both Python clients. Broker rejection, malformed reason counts,
  connection loss and timeout return errors; MQTT 5 No Subscription Existed succeeds.

### Connection negotiation and WebSocket correctness

- Enforce CONNACK Maximum QoS and retain/wildcard/shared/subscription-identifier
  availability before sending new commands, with typed Rust errors and localized
  Python/CLI diagnostics. Maximum QoS leaves subscription QoS unrestricted.
- Replace capabilities on each reconnect. Hold incompatible accepted publications
  in order within existing queue budgets until a compatible connection, preserving
  unresolved packet IDs; exchanges awaiting PUBCOMP can still complete via PUBREL.
- Validate established-connection MQTT 5 AUTH method, direction and order before
  invoking the authenticator. Preserve ordinary traffic during reauthentication,
  include the original method in successful CONNACK and AUTH responses, and reset authentication state
  on reconnect.
- Add initial MQTT 5 enhanced authentication across the Rust broker/client, with
  connection-owned algorithm state, zero or multiple AUTH rounds, binary challenge
  data and required client verification of final CONNACK data. Only successful
  authentication permits takeover, Session recovery, `Connected` and replay.
- Add broker `AuthReply`, `EnhancedAuthSession` and optional
  `Authenticator::begin_enhanced_auth`; the default factory preserves existing
  `authenticate` implementations. Add client `EnhancedAuth`/`AuthSession` and
  `ClientConfig::enhanced_auth`. Each attempt gets fresh state; fixed deadlines,
  cancellation and MQTT data-length checks bound the exchange. A self-contained
  `enhanced_auth` example demonstrates both peers. Applications supply the
  algorithm. The CLI has no enhanced-auth callbacks or reauthentication command.
- Check initial AUTH and successful CONNACK packet sizes against the client's
  Maximum Packet Size before takeover or Session changes. Oversized challenges
  or final proofs receive a fitting `PacketTooLarge` rejection, or a connection
  close when even the minimal rejection exceeds the limit.
- **Rust source compatibility:** `ClientConfig` gains
  `enhanced_auth: Option<EnhancedAuth>` (default `None`). Complete struct literals
  must add this field; builder and `..Default::default()` construction remain
  usable. Enhanced authentication with MQTT 3.1/3.1.1 is rejected before network
  access or algorithm factory invocation.
- Enforce the configured client receive-packet limit in all protocol versions,
  including limits above the default, and honor MQTT 5 Server Keep Alive from CONNACK.
- Negotiate Topic Alias limits independently in each direction. Reject alias zero,
  remove inbound aliases before application delivery or storage, and reset maps
  on reconnect so aliases cannot leak into another connection's deliveries.
- Accept `mqtt` within WebSocket subprotocol lists or repeated headers and return
  HTTP 400 when absent. Reject text messages and complete empty-buffer reads immediately.
- Add local WS/WSS broker-client round trips for MQTT 3.1, 3.1.1 and 5.0,
  QoS 0/1/2 and unsubscribe. Public TCP, TLS, WS and WSS round trips passed 72 checks
  against `test.mosquitto.org`, `broker.hivemq.com` and `broker.emqx.io` with sync and async Python clients.
- Load the bundled Mozilla roots (`webpki-roots`) when no `ca_pem` is configured, so
  `mqtts://` and `wss://` verify public brokers instead of rejecting every chain with
  `UnknownIssuer`. A custom CA still replaces the store, and an empty CA remains a
  configuration error.

### Publication completion and session recovery

- Publication acceptance is separate from completion. `ClientEvent::Published`
  and Python `on_publish` report a QoS 0 write, QoS 1 PUBACK, or QoS 2 PUBCOMP.
- MQTT 5 negative publication acknowledgements emit `PublishRejected` without
  reporting a successful publication.
- Stored exchanges retain their direction, packet ID, handshake phase and send
  order during session recovery, including redb-backed broker restarts.
- MQTT 5 Clean Start retains a new session according to its expiry interval;
  DISCONNECT expiry changes update or discard the stored session and exchanges.
- Python publication callbacks run serially on an independent worker. Callback
  slot locks are released before Python code runs, allowing callback replacement.

### Durable publication batching

- The built-in redb broker commits one publication phase's retained update, persistent
  and offline recipient queue writes, and exchange records in a single redb transaction
  before PUBACK/PUBREC/PUBCOMP. QoS 1 inbound journaling and clearing share that
  transaction; QoS 2 PUBLISH and PUBREL each commit once.
- Per-recipient offline quota refusal still drops only that recipient; required retained
  quota refusal rolls back the phase, while Will retention refusal skips only the
  retained write. Memory stores and custom or replaced store handles keep sequential
  trait-call semantics, and batch failures increment `mqtt_store_errors_total` once at
  the batch boundary.
- Add `--subscribers` and `--online-subscribers` to `scripts/persistent_ack.py` for
  multi-receiver redb acknowledgment and replay probes.

### Retained quota accounting

- The built-in redb retained store maintains transactional entry/byte usage metadata
  instead of scanning every retained record for each quota check or write. Missing
  metadata is backfilled from a scan on open or first write, raw retained table writes
  invalidate it, and `matching`/`list` still scan all records; replacement, quota
  refusal and legacy data behavior remain unchanged.
- Retained redb reads validate encoded records through a borrowed payload view:
  quota checks, expiry purges, usage backfill and unmatched `matching` candidates avoid
  copying payload bytes, while `matching` still validates every record and only
  materializes returned messages.

### Persistent offline queue storage

- The built-in redb message store keeps each offline queue entry in its own
  `offline_entries` record with per-client metadata (next sequence, count, charged
  bytes) instead of decoding and re-encoding the whole queue on enqueue, promote or
  expiry purge. Legacy single-blob queues remain readable and migrate lazily on the
  next write or purge; entry/byte budgets, DropOld eviction, sequence/expiry behavior,
  corruption reporting and atomic commits are preserved.
- Built-in redb offline replay snapshots up to the active send window (at most 64)
  front entries and commits expired or oversized discards together with all promoted
  outbound exchanges in one transaction before emitting PUBLISH. Expired and
  oversized counters increment only after that commit; memory and custom or replaced
  stores keep sequential per-entry replay. `Session::send_available()` reports the
  remaining outbound publish quota for the active connection.
- Built-in redb expiry sweeps batch up to 64 expired retained entries or offline
  client queues per write transaction and skip committing batches that removed
  nothing. Candidates are rechecked inside the write transaction so replacements and
  concurrent queue updates survive; a failed commit rolls back the whole batch.

### Subscription delivery batching

- A SUBSCRIBE packet with multiple accepted filters snapshots the persistent
  session's route set once before retained delivery instead of once per filter.
- Retained subscription delivery handles up to 64 matched messages per action batch,
  allowing the built-in redb backend to commit all promoted outbound exchanges in
  that batch together before emitting its PUBLISH frames. Retained order, expiry,
  packet-size drops, Retain Handling and SUBACK ordering remain unchanged.

### Redb exchange cleanup

- Built-in redb clears selected restored oversized outbound exchanges and all
  client-scoped inbound/outbound exchange rows in a single write transaction instead
  of one commit per packet ID. Empty bulk clears skip commits, and a failed commit
  rolls back the whole batch.

### Redb borrowed-slice reads

- The built-in redb backend uses a borrowed byte-slice value wrapper that preserves the
  legacy `Vec<u8>` table type name and on-disk encoding while decoding values in place
  instead of reconstructing an owned value on every read. Retained matching/get/quota
  reads, offline replay/enqueue, session recovery, notifications and outbound listings
  decode directly from borrowed slices; existing databases, store traits and public APIs
  remain compatible.

### Protocol and broker hardening

- Reject unknown fields in broker TOML, CLI connection-profile TOML, and authentication
  files instead of silently ignoring configuration typos.
- Reject configuration reloads that change listener bindings or any startup-only setting
  instead of logging a no-op reload; only authentication, ACL, and TLS policy changes apply.
- Add `mqtt broker --topic-alias-max <MAX>` to override `topic_alias_max` from the CLI
  (`0` keeps inbound MQTT 5 topic aliases disabled).
- Unknown MQTT 5 PUBREL now completes with `PUBCOMP(PacketIdNotFound)`; MQTT 3
  keeps a reasonless successful completion. The client keep-alive window anchors
  at first activity and is not postponed by inbound traffic.
- Reject zero queue byte budgets and `receive_maximum = 0` before connecting, with
  typed `ProtoError::MalformedProperty` errors.
- `BrokerConfig::validate` returns typed `BrokerConfigError` values carrying the
  offending field name, including the new non-zero `expiry_sweep_interval` check.
- Validate protocol decode/encode boundaries strictly (CONNECT version, Will flag
  consistency, CONNACK reason codes, QoS 0 DUP, property value ranges and wire
  length representability) and keep encoding atomic on error.
- Serialize accept admission to close the broker accept-race; start the CLI
  broker's periodic `$SYS` publishing loop.
- Resolve `-p/--profile` for the CLI `pub`/`sub`/`bench` commands, with explicit
  `--uri` taking precedence and unknown profiles reported as usage errors.
- Route offline queue accounting through the private broker queue with incremental
  byte tracking and the router round-robin cursor per shared group.
- Emit `ClientEvent::ConnectFailed` only for terminal connect failures; stop
  retrying on auth/identity rejection and reconnect on transport errors.
- Cover the Python stub/runtime contract in both directions, expose runtime
  `SubscribeOptions`, and run Python subscription callbacks on the shared callback
  worker (exceptions report through `sys.unraisablehook`).
- Python command-channel overflow now raises `RuntimeError` instead of
  `ConnectionError`; only a closed channel reports disconnection.
- Add a Windows Rust CI job and gate release/signing jobs to `v*` tags.

### Reliability and resource contracts

- Recover committed delayed Wills from redb after restart. Downtime counts toward
  the original deadline. Session resume before expiry cancels the pending Will.
- Enforce negotiated MQTT 5 Maximum Packet Size on complete outbound frames,
  independently of receive limits; CONNACK advertises the broker's 1 MiB receive
  limit. Reject zero limits and allow exact fits. New oversized client requests
  fail locally before acquiring IDs, quota or aliases, leaving the connection usable.
- Preserve bounded, ordered client publications across a smaller reconnect limit;
  defer PUBLISH while allowing fitting PUBREL completion. Broker deliveries are
  discarded per recipient, with durable cleanup before queue advancement and
  separate `mqtt_packet_too_large_dropped_total` accounting.
- Discard oversized deliveries to connected recipients before overflow handling,
  preserving their connections and fitting queued messages. Encode a normal,
  property-free MQTT 5 DISCONNECT in two bytes so tiny peer limits permit graceful
  shutdown without triggering the client's Will.
- Check live `$SYS` updates against each recipient's packet limit before online
  queue admission, including Subscription Identifiers, so an oversized update
  cannot displace a fitting update.
- Fit diagnostic responses by removing permitted optional properties; retain
  mandatory fields and authentication data, and close when those cannot fit.
  Received oversized MQTT 5 frames get a fitting `PacketTooLarge` DISCONNECT
  before closure. MQTT 3 wire behavior and codec receive constructors are preserved.
- **Rust source compatibility:** `SessionConfig` adds `max_packet_size` (default
  `u32::MAX`) and `protocol_version` (default V5). `CodecError::PacketTooLarge`
  gains `size`; Session/client errors add `{ size, max }` packet-size variants.
  Complete struct literals and exhaustive error matches may need updating.
- Bind persistent sessions and Wills to the authenticated principal. Recheck
  restored subscription ACLs and serialize client-ID takeover through old-actor cleanup.
- Propagate storage failures before dependent protocol writes. Restore complete
  subscriptions and expiry deadlines; atomically move offline messages into
  outbound exchanges. The CLI now uses its configured storage backend.
- Persist online QoS 1/2 deliveries for persistent subscribers before publisher
  acknowledgment. Reconnect waits for predecessor cleanup; expiry rechecks current
  ownership. Commit inbound QoS 2 completion before PUBCOMP and recheck retained
  expiry inside the deleting transaction.
- Validate packet-specific MQTT 5 properties, reason codes and frame boundaries;
  replay unfinished exchanges on reconnect and enforce keepalive response deadlines.
- Bound Session publications, broker delivery, Rust command/event staging and Python event/callback queues
  by entries and data bytes. Independent shutdown control waits for network and
  driver exit even when application queues or callbacks stall.
- Rust `Client::connect` now returns `EventReceiver`; explicitly typed Tokio
  receivers must migrate. Event staging holds 256 entries / 64 MiB and backpressures
  until receipt. Command staging has an independent byte budget and rejects overflow.
  Closing or dropping the event receiver opts out of notifications without stopping
  the client.
- Wait for publication completion in Python one-shot helpers. Correct read-only
  properties, byte return types, optional subscription options and CA-only TLS defaults.
- Decode URI credentials, apply explicit-credential precedence and preserve
  WebSocket paths and query strings. Metrics distinguish admission, writes,
  acknowledgments, queue refusal and storage errors.

### Validation

- Deterministic Rust and Python subscription regressions, protocol alias
  checks on actual CONNECT packets, and Python concurrency/callback tests.
- Verify Rust automatic reconnect across all three protocol versions on mqtt-rs,
  Mosquitto, EMQX and NanoMQ, and initial MQTT 5 AUTH with Mosquitto's `mirror` fixture.
- Exercise redb write exhaustion and process termination during QoS 1 and 2 recovery.
- Split the codec and session test suites into thematic submodules while retaining
  every test, plus offline-queue capacity, callback-worker, stub-contract and
  API-description parity gates.

### Packaging

- Rust crates use the `rs-mqtt-*` registry names; Rust library target names,
  the `mqtt` CLI executable and the `pyrs-mqtt` Python distribution are unchanged.
- Versioned internal crate dependencies and a shared Cargo/Python package version.
- MIT license text in each distributable crate, Python long description, typed
  package metadata and an optional `test` dependency group.
- Raise the minimum Rust version to 1.100 and retain `no_std` core builds.
- Upgrade the optional broker backend to redb 5.0.1.
- CI installs coverage/fuzz tools, uses the native line-coverage threshold,
  checks license/advisory/source policy and guards the declared Rust minimum version.
- Named Rust test gates fail if no passing tests execute; workspace CI includes
  all features and locked dependencies.

### Release limitations

- This candidate is alpha software. Long-duration soak and reference-hardware
  production SLO validation are not complete.
- Final cross-platform release artifacts still require validation.
- Registry names, publishing permissions and final release tag must be
  confirmed before uploading artifacts.
- Stored records without a principal cannot resume. Nonempty unexpired legacy
  session queues require explicit migration; custom message stores must implement
  the fallible offline-queue and atomic-promotion contract.
- A crash before the delayed Will is committed can lose it. A crash after fanout
  but before deletion can cause redelivery during live operation or with custom stores.
  Built-in redb startup recovery commits retained changes, offline queues and deletion
  together per overdue Will. In-memory Wills remain process-local.
