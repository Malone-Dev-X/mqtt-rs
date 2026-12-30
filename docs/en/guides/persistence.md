---
title: "Persistence with redb"
description: "Enable redb-backed broker persistence, retained data, sessions, and crash recovery."
tags:
  - docs
status: new
---

## Persistence with redb

Keep **committed** sessions, offline messages, outbound exchanges, inbound persisted state,
and retained messages across broker restarts. The default backend is memory and
does not survive a crash. The optional `redb-store` feature supplies embedded KV storage (ADR-0012).

### 1. Enable storage

```bash
cargo build -p rs-mqtt-cli --features redb-store
```

!!! note "redb-store feature"
    The CLI's `redb-store` feature enables the broker backend.
    Selecting `Redb` without this feature fails startup before any listener binds.

Programmatic Rust configuration:

```rust
use mqtt_broker::{BrokerConfig, StoreBackend, shared_with_backend};

let cfg = BrokerConfig {
    store_backend: StoreBackend::Redb("data.mqtt.redb".into()),
    ..BrokerConfig::default()
};
let shared = shared_with_backend(cfg)?;
```

CLI configuration (`--config broker.toml`, serde externally tagged representation):

```toml
# broker.toml
store_backend = { redb = "data.mqtt.redb" }
```

See [configuration files](configuration.md) for all broker TOML fields, defaults,
and CLI override behavior.

### 2. Semantics

- Session metadata stores the principal and complete subscription options, including
  QoS, No Local, RAP, Retain Handling and Subscription Identifier. Filter strings keep
  empty levels and shared prefixes. Subscription changes commit before SUBACK/UNSUBACK;
  startup restores authorized routes so new offline arrivals are durable before publisher ACK.
  A SUBSCRIBE with multiple accepted filters snapshots the route set once before retained delivery.
- Offline messages belong to `MessageStore`. Each queued message is promoted to an
  outbound exchange in one backend transaction, before writing its PUBLISH. Replay
  follows the peer's receive window and leaves waiting messages in storage. Online
  QoS 1/2 deliveries to persistent subscribers use this same queue before publisher
  acknowledgment, so disconnect/takeover cannot discard waiting messages. Its
  `offline_queue_max_entries/bytes` limits and overflow policy apply while online too.
  The built-in redb backend stores each queued entry in its own record with a per-client
  metadata header (next sequence, entry count, charged bytes); enqueue, promote and
  expiry purge touch only changed entries, and legacy single-blob queues remain readable
  and migrate lazily on the next write or purge. On replay the built-in redb backend
  snapshots up to the active send window (at most 64) front entries, commits expired or
  oversized discards together with all promoted outbound exchanges in one transaction,
  and then emits PUBLISH; expired or oversized counters advance only after that commit.
  Memory, custom and replaced stores keep sequential per-entry replay.
- Retained subscription delivery applies up to 64 matched retained messages per action
  batch; the built-in redb backend commits their outbound exchange records together
  before sending that batch's PUBLISH frames while preserving retained order, expiry,
  packet-size drops, Retain Handling and SUBACK ordering.
- Built-in redb publication batching: when `shared_with_backend` selects redb and all
  three store handles remain unreplaced, one action phase commits its retained update,
  persistent/offline recipient queue writes, and exchange records in a single redb
  transaction before any dependent PUBACK/PUBREC/PUBCOMP. A per-recipient queue quota
  refusal drops only that recipient; a required retained-quota refusal rolls the whole
  phase back, while a Will skips only the retained write. Memory stores and custom or
  replaced store handles keep sequential per-call semantics. Store errors at the batch
  boundary increment `mqtt_store_errors_total` once with `operation="publication_batch"`.
- Inbound QoS 1 commits its journal write and clear in the publication's batch before
  PUBACK (sequential stores clear after PUBACK is written). Inbound QoS 2 persists before
  PUBREC, delivers once on PUBREL, and commits delivery, retained update, recipient queues
  and inbound clearing together before PUBCOMP. A QoS 1 PUBLISH reusing a pending inbound
  QoS 2 identifier leaves that exchange intact. MQTT 5 replies with PUBACK `0x91`
  (Packet Identifier in use). MQTT 3.1.1 closes the connection. Inbound/outbound IDs
  are independent.
- Outbound records store the original PUBLISH, handshake phase, and send order.
  Successful PUBREC persists the awaiting-PUBCOMP phase before sending PUBREL.
  Recovery reuses the packet ID and resends PUBREL in that phase, otherwise PUBLISH
  with DUP=1. Stored messages keep full topics without connection-scoped aliases.
  Bulk cleanup of a client's inbound/outbound rows and of oversized restored outbound
  records uses one built-in redb transaction per call; empty clears skip commits.
- Replay respects the new send window, preserves order across packet-ID wraparound,
  and retains records beyond the connection channel/window capacity. PUBREL does
  not consume PUBLISH quota. Clean starts and expiry clear both exchange directions.
- MQTT 5 Clean Start resets the previous session; Session Expiry Interval controls
  retention of the new session on disconnect. MQTT 3 uses Clean Session.
- Delayed Wills commit retained data, persistent recipient queues, outbox notifications and schedule
  deletion together. Session generations prevent stale routes from targeting a replacement session.
  Session deletion atomically clears metadata, exchanges, offline queues and durable wakeups.
  `will_outbox_max_entries` and `will_outbox_max_bytes` bound the independent notification budget.
  Durable wakeups merge per session; live notifications bind to the original connection and broker boot.
  Claiming a live notification commits its deletion before a single channel attempt, so a subsequent
  crash can lose that live delivery. This does not provide end-to-end exactly-once delivery.
- Background `sweep_once` removes expired offline/retained messages and increments
  `mqtt_{offline,retained}_expired_purged_total`.
  Session deletion takes the client-ID admission lock, skips active/finalizing
  instances and rechecks current expiry. Retained deletion rechecks expiry in its
  write transaction, preserving replacements committed after the initial scan; built-in
  redb sweeps batch up to 64 expired retained entries or offline client queues per
  commit and skip commits for unchanged batches, while failed commits roll back the batch.
  Session, offline and retained deadlines use wall-clock milliseconds on disk and
  monotonic time at runtime; downtime counts toward expiry. Host clock changes
  affect deadlines reconstructed after restart.
- Store operations return `StoreResult`: absent records, backend failures and invalid
  records remain distinct. A failed read or commit stops the dependent acknowledgment
  or send. Retained subscription delivery uses the complete action executor,
  preserving properties, QoS and RETAIN=1.
- Retained message budget: `retained_max_entries` and `retained_max_bytes` bound the total
  retained topics and charged bytes (0 = unlimited; default 10 000 entries / 64 MiB).
  Charged bytes = UTF-8 topic + payload + encoded properties.
  The built-in redb store maintains transactional entry/byte usage metadata for quota
  checks; missing metadata is backfilled by scanning retained data on open or the first
  write, direct retained table writes invalidate it, and `matching`/`list` still scan
  all records.
  On quota rejection, a PUBLISH with RETAIN=1 is refused: QoS 1 replies PUBACK `0x97`,
  QoS 2 replies PUBREC `0x97`; existing retained values are left unmodified.

### 3. Client local persistence

The optional client store is independent from broker redb. Configure
`ClientConfig::persistence_path(path)` in Rust or `persistence_path` on
`pyrs_mqtt.Client`/`AsyncClient` in Python (keyword-only alongside `clean_start`).

- The store is a versioned, checksummed file written with atomic replacement. It saves
  acknowledged subscriptions (complete options), offline publications, outbound QoS 1/2
  exchanges with packet ID/phase/order, and inbound QoS 2 exchanges.
- On restart, unacknowledged/queued publications replay in original order and
  acknowledged exchanges are removed from disk before publication completion is reported.
  When CONNACK reports no session (`session_present=false`), saved subscriptions are
  re-subscribed automatically; when the broker retains the session, exchanges resume
  without resubscribing.
- The file is bound to client ID, broker URI, username, and protocol version. A corrupt
  file, foreign identity, or concurrently active use of the same path fails initialization
  before network access and leaves existing bytes untouched. `clean_start=true` clears
  saved state; persisted files never contain the password.
- A failed local checkpoint returns an I/O error, does not claim acceptance, and does not
  send the publication. Local persistence does not change Python asyncio event delivery or
  control-plane semantics.

Example:

```rust
let config = mqtt_client::ClientConfig::new("mqtt://127.0.0.1:1883", "sensor-1")
    .clean_start(false)
    .session_expiry_interval(Some(3600))
    .persistence_path("sensor-1.state");
```

```python
client = pyrs_mqtt.Client(
    "mqtt://127.0.0.1:1883",
    "sensor-1",
    session_expiry_interval=3600,
    clean_start=False,
    persistence_path="sensor-1.state",
)
```

### 4. Verification and limits

- `redb_stores_survive_restart` writes, drops, reopens, and checks all four categories.
- `tests/persistence.rs` also completes real QoS 1/2 exchanges after reopening redb,
  including the PUBREL phase, inbound QoS 2, original IDs/order, and send-window 1.
- Tests abort the connection task after the peer receives PUBREC or PUBREL and reopen redb.
  They verify a single inbound delivery and replay of outbound PUBREL with the original packet ID.
  A second reopen after the handshake confirms that the pending record was cleared.
- Legacy PUBLISH-only records remain readable. Their missing handshake phase and
  order cannot be recovered: they await PUBACK/PUBREC and use packet-ID order.
- Without a configured client store, client reconnection retains pending messages in
  memory only. Session Present resumes exchanges; a new broker session restarts
  application messages and can duplicate an earlier delivery. Broker redb does not add
  client disk storage; use the optional client `persistence_path` store above for
  restarts.
- Sessions without a stored principal are not restored: older records cannot establish
  ownership. Legacy `queued_outbound` metadata is not a durable offline queue; current
  offline entries are stored exclusively through `MessageStore`. A nonempty legacy
  queue fails startup/recovery without deleting its data and requires explicit migration.
- Regressions cover one-slot replay, complete subscription snapshots, expiry after
  reopen, durable offline arrivals, retained exchanges, backend read/sync failures,
  corrupt records and atomic queue promotion. A real CLI process is forcibly ended
  and restarted to verify retained persistence.
- Deterministic regressions cover online delivery recovery, paused predecessor
  cleanup, stale expiry scans, failed inbound clearing before PUBCOMP, packet-ID
  reuse after restoration, and retained replacement between scan and deletion.
- `cargo test --locked -p rs-mqtt-broker --features redb-store --lib store_redb::tests`
  injects `StorageFull` on backend writes to the session, offline, outbound, inbound and retained tables.
  After reopening, the previous committed value is readable and new writes succeed.
- `store_redb::tests::publication` and `actor::tests::publish_batch` verify single-commit
  publication phases for QoS 0/1/2, retained plus multi-recipient fanout, Will quota
  tolerance, partial recipient quota refusal, required/optional retained refusal rollback,
  injected commit failure before acknowledgment, and reopen durability.
  `actor::tests::subscribe_batch` verifies multi-filter route snapshot and bounded
  retained-delivery commit counts, retained order and persisted outbound state.
  `store_redb::tests::exchanges` and
  `actor::tests::packet_size::redb::oversized_restored_outbound_records_clear_in_one_commit`
  verify single-commit exchange cleanup, unchanged-clear skipping and rollback.
- `scripts/persistent_ack.py --subscribers N` and `--online-subscribers N` extend the Linux
  redb acknowledgment probe with N offline and/or N online persistent receivers; every
  receiver must replay or acknowledge the full ordered stream and drain cleanly after restart.
- `cargo test --locked -p rs-mqtt-cli --features redb-store --test persistence` kills the broker with
  connections open after SUBACK, offline publish acknowledgments, partial QoS 1 acknowledgment, PUBREC,
  PUBREL and completed QoS 2 processing. Restarts check ordering, DUP, packet IDs and handshake phase.
- `store_redb::tests::offline` covers incremental per-entry queue writes, byte/entry
  budgets with DropOld eviction, sequence continuity across reopen, expiry purge,
  commit failure rollback, corrupt metadata/entries/legacy blobs, lazy migration
  of legacy single-blob queues on write and purge, and batched promotion of mixed
  discards and outbound states with stale-ownership rejection; `actor::tests::offline_batch`
  verifies one-commit replay, commit rollback and commit-gated expiry metrics. Offline
  and retained purge tests verify bounded multi-batch commits, unchanged-batch commit
  skipping and whole-batch rollback.
- Retained quota tests: `store::retained::tests` covers in-memory inclusive charging,
  rejection preserving the old value, replacement within budget, and expiry charge reuse;
  `store_redb::retained::tests` mirrors rejection under a write transaction, `can_set`
  read-transaction parity, and reopen keeping pre-existing over-budget data without
  deletion. `store_redb::retained::tests::accounting` also covers incremental usage
  accounting across replacement/deletion, properties, legacy backfill on write/open,
  corrupt metadata and raw-write invalidation, failed-commit rollback, and Will updates.
  `actor::tests::retained_quota` verifies QoS 1 PUBACK `0x97`, QoS 2 PUBREC
  `0x97` with clean-start and persistent sessions, PUBREL-batch rejection keeping the
  exchange pending without a success PUBCOMP, and packet-ID reuse after a `0x97` rejection.
- Will publications and recovered Wills tolerate a retained-quota refusal: the retained
  write is skipped (counted in `mqtt_retained_quota_rejected_total`, logged) and the
  subscribers still receive the Will; a quota refusal never fails a CONNECT handshake
  nor aborts boot-time Will recovery of sibling records.
- These checks do not prove cross-recipient transaction atomicity for memory or custom
  stores, all crash instruction points, physical filesystem exhaustion, or SLO-scale
  durable throughput. Built-in redb batches run through the bounded off-thread boundary;
  reference-hardware latency still needs measurement.

### Related

- [Architecture](../explanation/architecture.md): `SessionStore`, `MessageStore`, and `RetainedStore`.
- [Conformance](../explanation/conformance.md): persistence and crash replay regression tests.
