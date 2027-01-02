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
- MQTT 5 UNSUBACK reports `Success` for removed filters and `NoSubscriptionExisted`
  for absent filters per entry. UNSUBSCRIBE reconciles stale session snapshots (such as
  filters dropped by ACL restore) but skips the snapshot commit when the stored
  subscription set already matches the router; MQTT 3 wire behavior is unchanged.
- Multi-filter SUBSCRIBE packets snapshot the client's current filters once and update
  them locally, avoiding a full router scan per request while preserving duplicate
  renewal and `max_subscriptions` rejection semantics. File ACL publish/subscribe
  checks iterate principal and group rules directly without temporary collections.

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

### Redb persistence and batching

- With the built-in redb store active and unreplaced, one action phase commits its
  durable effects in a single transaction before dependent protocol output: retained
  updates, persistent/offline recipient queue writes and inbound/outbound exchange
  records. QoS 1 inbound journaling and clearing, and QoS 2 PUBLISH and PUBREL, commit
  once per phase; per-recipient quota refusal stays isolated, required retained refusal
  rolls back the phase, and a Will skips only the retained write. Memory stores and
  custom or replaced handles keep sequential trait-call semantics, and batch failures
  count once in `mqtt_store_errors_total`.
- Retained quota checks use transactional entry/byte metadata, with legacy backfill on
  open or first write and invalidation on raw retained writes; `matching`/`list` still
  validate all records, and retained reads copy payload bytes only for returned
  messages. Offline queues keep one row per entry plus per-client sequence/count/byte
  metadata, migrating legacy single-blob queues lazily on write or purge.
- Replay, expiry sweeps, subscription route snapshots, retained delivery and exchange
  cleanup use bounded transactional batches (at most 64 entries/messages/clients per
  batch or the active send window) and skip commits when nothing changed. Candidates
  are revalidated inside write transactions so concurrent replacements and queue
  updates survive; failed commits roll back the batch. `Session::send_available()`
  exposes remaining outbound publish quota for replay batching.
- The built-in redb value wrapper preserves the legacy `Vec<u8>` type name and on-disk
  encoding, so existing databases remain readable. `scripts/persistent_ack.py` adds
  `--subscribers` and `--online-subscribers` for multi-receiver redb acknowledgment
  and replay probes.

### Protocol and broker hardening

- Reject unknown fields in broker TOML, CLI connection-profile TOML, and authentication
  files instead of silently ignoring configuration typos.
- Honor `overflow_policy = "drop_old"` for online delivery queues as well as stored
  queues: full or byte-budget-limited online queues evict the oldest queued delivery and
  keep the newest; a single oversized message is still rejected without evicting, while
  `drop_new` and `disconnect` semantics remain unchanged. `mqtt_outbound_evicted_total`
  counts each online queue eviction.
- Add `Acl::allow_publish_topic`, a defaulted trait hook taking a validated `TopicName`.
  Broker publish and Will checks use it so the built-in file ACL avoids rebuilding the
  topic per message while existing custom ACL implementations keep working through
  `allow_publish`.
- Keep a per-client router subscription index so client snapshots and session cleanup
  touch only the target client's subscriptions instead of traversing the full routing
  trie, while preserving duplicate/replacement and shared-subscription wire semantics.
- Skip retained-message delivery when a shared subscription is created while still
  registering the route and snapshotting persistent sessions, matching MQTT 5 and
  Mosquitto; add broker integration and differential interop regressions.
- Group normal overlapping recipients by client, generation, No Local and Retain As
  Published so conflicting subscriptions no longer inherit another subscription's
  suppression or RAP flag; add router, broker and differential interop regressions.
- Reject client PUBLISH and Will messages on broker-owned `$SYS` topics before session,
  routing, or retained storage: MQTT 5 returns PUBACK/PUBREC `NotAuthorized`, MQTT 3
  completes the acknowledgement handshake without delivery, and broker `$SYS` metrics
  remain authentic.
- Reject client PUBLISH packets carrying server-only Subscription Identifier properties
  as MQTT 5 protocol errors (DISCONNECT 0x82) before session, routing, or retained
  storage, preventing spoofed subscription identifiers from reaching subscribers.
- Discard pre-existing Subscription Identifier properties when constructing live and
  retained `RoutedPublish` deliveries so stale persisted retained/outbound records
  cannot forward spoofed identifiers.
- Round remaining MQTT 5 Message Expiry intervals up while the deadline is still in
  the future, so live and immediate retained deliveries do not report expiry 0 after
  sub-second processing delays and match Mosquitto's preserved intervals.
- Send MQTT 5 DISCONNECT with the mapped `CodecError::v5_reason()` before closing on
  malformed inbound frames instead of closing silently; structural failures remain
  Malformed Packet (0x81), protocol-semantic violations map to Protocol Error (0x82),
  invalid Topic Alias values map to Topic Alias invalid (0x94), and PacketTooLarge retains 0x95.
- Reject invalid subscription option combinations (shared No Local, QoS 3, Retain Handling 3,
  zero/duplicate Subscription Identifier) and invalid ACK reason codes as Protocol Errors
  with DISCONNECT 0x82 instead of misclassifying them as Malformed Packet.
- Reject MQTT 3.1/3.1.1 CONNECT packets that set the Password Flag without the User Name
  Flag while continuing to allow MQTT 5 password-only credentials.
- Release unknown PUBREC acknowledgements with PUBREL Packet Identifier not found (0x92)
  in MQTT 5 and with a reason-less PUBREL in MQTT 3 instead of silently ignoring them.
- Adopt the MQTT 5 `AssignedClientIdentifier` from CONNACK for automatic reconnects when
  CONNECT used an empty client ID, reject assignments for non-empty requested IDs or empty
  assigned values, and reject Session Present=1 after Clean Start in the client handshake.
- Persist the adopted MQTT 5 `AssignedClientIdentifier` in client local storage so reconnects
  and restarts with `clean_start=false` reuse the assigned identity and resume the broker
  session; `clean_start=true` clears the remembered identifier, failed checkpoints roll back,
  and earlier local-store files migrate without an assigned identifier on open.
- Send MQTT 5 DISCONNECT with the mapped codec or session close reason from the Rust client
  on inbound malformed/protocol errors instead of closing silently, while respecting the
  peer Maximum Packet Size; restore persisted subscriptions only when the current CONNACK
  capabilities allow their shared, wildcard and Subscription Identifier features.
- Send MQTT 5 DISCONNECT before closing on session-level close actions (protocol error,
  keep-alive timeout, receive maximum exceeded, outbound quota full) instead of a silent
  EOF, matching Mosquitto for invalid Topic Alias closes.
- Close connections when a server receives a second CONNECT or server-only packets
  (CONNACK, SUBACK, UNSUBACK, PINGRESP), and when a client receives client-only packets
  (CONNECT, CONNACK, PINGREQ, SUBSCRIBE, UNSUBSCRIBE) instead of silently ignoring them;
  MQTT 5 sends DISCONNECT `ProtocolError` before closing.
- Return CONNACK `ClientIdNotValid` (MQTT 3.1.1 return code 0x02) for empty MQTT 3.1
  client IDs and empty MQTT 3.1.1 IDs without Clean Session instead of closing during
  CONNECT decoding; recognized CONNECT protocol names with unsupported levels return
  the pre-v5 CONNACK `UnsupportedProtocolVersion` (return code 0x01), matching Mosquitto.
- Validate MQTT 5 properties in Rust `Client::publish_properties` before enqueueing:
  reject server-only Subscription Identifiers, disallowed property IDs or values, and
  wildcard Response Topics locally with `ClientError::Proto`.
- Validate MQTT 5 Will properties in `ClientConfig` before opening a connection so invalid
  Will property IDs or values fail locally instead of sending a rejected CONNECT.
- Defer early publish `$SYS`/ACL authorization for Topic-Alias-only PUBLISH packets
  until after session alias resolution, so authenticated ACL clients are not denied on
  the empty placeholder topic.
- Reject `ResponseTopic` properties containing `+` or `#` wildcard characters during
  MQTT 5 property validation, matching the Response Topic wire contract on decode.
- Report ACL-denied PUBLISH packets with MQTT 5 PUBACK/PUBREC `NotAuthorized` while
  keeping the connection usable; MQTT 3 completes its acknowledgement handshake without
  delivery, matching Mosquitto instead of disconnecting the client.
- Clear shared-group round-robin cursors when the last member leaves or a session ends,
  preventing unbounded router memory growth under subscription churn; skip the cursor
  lock for normal fanout and sticky routing.
- Release client admission lock entries when a waiting connection attempt is cancelled or
  times out, preventing unbounded registry growth under repeated same-client-ID contention.
- Skip the global publish rate-limiter mutex when `publish_rate_limit_global` is unset
  or zero, removing cross-connection lock contention from the default ingress path.
- Reject configuration reloads that change listener bindings or any startup-only setting
  instead of logging a no-op reload; only authentication, ACL, and TLS policy changes apply.
- Handle Unix `SIGTERM` alongside `SIGINT` in the CLI broker so service managers and
  containers trigger the same graceful shutdown, listener drain, and OTLP flush path.
- Reuse `SnapshotRecorder` series through a read-mostly hash index keyed by the
  `metrics::Key` hash, avoiding per-call owned-string allocation and exclusive map
  contention when metrics or OTLP recording is enabled; snapshots and Prometheus/OTLP
  output remain deterministically sorted.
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

- Honor MQTT 5 `MessageExpiryInterval=0` as immediate expiry instead of unlimited,
  and attach absolute expiry deadlines to bounded online deliveries so queued
  messages are dropped after expiry and remaining seconds are decremented on dequeue.
- MQTT 5 retained publications with `MessageExpiryInterval=0` replace any previous
  retained value by deleting it immediately instead of storing an already-expired
  entry, so a full retained quota no longer rejects an immediately expiring publish.
- Drop already-expired MQTT 5 messages before offline queue admission or redb
  publication planning, preventing zero-expiry traffic from consuming offline quota,
  evicting queued deliveries under DropOld, or disconnecting persistent subscribers.
- Add memory and redb regressions covering every Clean Start × Session Expiry
  combination (absent, zero, finite, unlimited) across disconnect and reconnect.
- Verify redb offline deadlines survive reopen with downtime counted and live
  deadlines reconstructed, and update stale conformance/ADR notes that claimed
  cross-restart expiry was not restored.
- Clamp `new_auth_entry` iteration counts below 1 to 1 so stored metadata matches
  the applied key schedule, and reject `mqtt auth-hash --iterations 0` with exit
  code 2 and no stdout entry.
- Start the CLI OTLP capture runtime before listener accept loops spawn, so the
  first connections after startup retain trace context and export connection spans
  instead of logs without traces.
- Clear the OTLP global capture target on runtime shutdown or drop when it still
  points to that runtime, preventing stopped exporters from retaining the broker
  and capturing unrelated later events.
- Reject empty or whitespace-padded ACL principal names alongside invalid group
  names, matching auth-file username validation.
- Reject `--auth-file` entries with zero `iterations` as malformed instead of
  silently verifying them with a single hash application.
- Client local persistence now holds an OS advisory lock on a sibling `.lock`
  file for cross-process exclusion, cleans stale temp files after crash recovery,
  and verifies process abort before sync/rename preserves the previous committed
  file while abort after rename keeps the new file and releases the lock.
- Run the real Mosquitto 2.x + Paho differential interoperability suites in the
  `interop-regression` CI job, covering both brokers across MQTT 3.1/3.1.1/5.0,
  QoS 0/1/2, TCP/TLS/WS/WSS, Will/offline replay, retained deletion, Receive
  Maximum 1, MQTT 5 subscription options (No Local, Retain As Published,
  Subscription Identifier, Retain Handling 2), shared subscriptions and retained
  Message Expiry decrement and expiry.
- Relax redb batch test I/O waits to a shared 10-second budget so loaded Windows
  CI runners do not turn store scheduling delays into spurious timeouts.
- Reject empty, whitespace-padded, and duplicate usernames when loading an auth
  file, returning typed `AuthFileInvalidUser` / `AuthFileDuplicateUser` errors with
  localized CLI diagnostics instead of silently matching the first duplicate entry.
- Accept bracketed IPv6 literals for direct `mqtts://` TLS by stripping URI brackets
  before constructing the rustls `ServerName`, and bracket unbracketed IPv6 hosts in
  `MqttUri::socket_addr`; WSS and OTLP HTTPS already stripped brackets.
- Requeue persisted client outbound exchanges to the front of the offline queue in
  original send order when CONNACK reports `session_present=false`, clearing stale
  inbound exchanges in one checkpoint so accepted publications beyond the new send
  window remain durable across restarts.
- `mqtt auth-hash` now rejects empty or whitespace-padded usernames with exit
  code 2 and no stdout entry, matching the `--auth-file` loader's validation
  instead of emitting a credential entry that cannot load.
- Keep draining client events in `mqtt sub` and `mqtt bench` subscribers while SUBACK
  waits are pending so retained/live bursts larger than the bounded event queue do not
  block the client engine or time out subscription setup; reconnect resubscription uses
  the same loop and pre-ready bench deliveries are not counted.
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
