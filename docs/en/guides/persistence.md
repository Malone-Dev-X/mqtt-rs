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
- Offline messages belong to `MessageStore`. Each queued message is promoted to an
  outbound exchange before writing its PUBLISH. Replay follows the peer's receive window
  and leaves waiting messages in storage. Online QoS 1/2 deliveries to persistent
  subscribers use this same queue before publisher acknowledgment, so disconnect or
  takeover cannot discard waiting messages; `offline_queue_max_entries/bytes` and the
  overflow policy apply while online too.
- Retained subscription delivery preserves retained order, expiry filtering, per-recipient
  packet-size drops, Retain Handling and SUBACK ordering.
- Inbound QoS 1 commits its journal write and clear before PUBACK; inbound QoS 2 persists
  before PUBREC, delivers once on PUBREL, and commits delivery, retained update, recipient
  queues and inbound clearing together before PUBCOMP. A QoS 1 PUBLISH reusing a pending
  inbound QoS 2 identifier leaves that exchange intact: MQTT 5 replies PUBACK `0x91`
  (Packet Identifier in use), while MQTT 3.1.1 closes the connection.
- Outbound records store the original PUBLISH, handshake phase and sequence. Successful
  PUBREC persists the awaiting-PUBCOMP phase before sending PUBREL; recovery reuses the
  packet ID and resends PUBREL in that phase or PUBLISH with DUP=1, keeping full topics
  without connection-scoped aliases. Replay respects the new send window, preserves order
  across packet-ID wraparound, retains records beyond channel/window capacity and does not
  charge PUBLISH quota for PUBREL. Clean starts and expiry clear both exchange directions.
- MQTT 5 Clean Start resets the previous session; Session Expiry Interval controls
  retention of the new session on disconnect. MQTT 3 uses Clean Session.
- Delayed Wills commit retained data, persistent recipient queues, outbox notifications and
  schedule deletion together; session generations prevent stale routes from targeting a
  replacement session. Session deletion atomically clears metadata, exchanges, offline
  queues and durable wakeups. `will_outbox_max_entries` and `will_outbox_max_bytes` bound
  the notification budget; durable wakeups merge per session while live notifications bind
  to the original connection and broker boot. Claiming a live notification commits its
  deletion before one channel attempt, so a crash can lose that live delivery; end-to-end
  exactly-once delivery is not provided.
- Background `sweep_once` removes expired offline/retained messages and increments
  `mqtt_{offline,retained}_expired_purged_total`. Session deletion takes the client-ID
  admission lock, skips active/finalizing instances and rechecks expiry; retained deletion
  rechecks expiry inside its write transaction so replacements committed after the initial
  scan survive. Deadlines use wall-clock milliseconds on disk and monotonic time at
  runtime; downtime counts toward expiry and host clock changes affect reconstructed
  deadlines.
- Store operations return `StoreResult`: absent records, backend failures and invalid
  records remain distinct. A failed read or commit stops dependent acknowledgment or send.
  Retained subscription delivery uses the complete action executor, preserving properties,
  QoS and RETAIN=1.
- Retained budget: `retained_max_entries` and `retained_max_bytes` bound total retained
  topics and charged bytes (0 disables the dimension; default 10,000 entries / 64 MiB).
  Charged bytes = UTF-8 topic + payload + encoded properties. Quota rejection refuses a
  RETAIN=1 PUBLISH with QoS 1 PUBACK `0x97` or QoS 2 PUBREC `0x97` and leaves existing
  retained values unmodified.

#### Built-in redb behavior

When `shared_with_backend` selects redb and all three store handles remain unreplaced,
the built-in store applies the durable phase contract: one action phase commits its
retained update, persistent/offline recipient queue writes and exchange records in one
transaction before dependent PUBACK/PUBREC/PUBCOMP. Per-recipient queue quota refusal
drops only that recipient; required retained refusal rolls the phase back, while a Will
skips only the retained write. Memory stores and custom or replaced handles keep
sequential per-call semantics; batch failures increment `mqtt_store_errors_total` once
with `operation="publication_batch"`.

Built-in redb storage keeps work incremental and bounded:

- Retained quota reads transactional entry/byte metadata; missing metadata backfills on
  open or first write, raw retained table writes invalidate it, and `matching`/`list`
  still validate all records. Borrowed record validation copies payload bytes only for
  returned messages.
- Offline queues keep each entry in its own row with per-client sequence/count/byte
  metadata; enqueue, promote and expiry purge touch changed entries only, and legacy
  single-blob queues remain readable and migrate lazily on write or purge.
- Offline replay snapshots the active send window (at most 64 front entries), commits
  expired or oversized discards together with promoted outbound exchanges before sending
  PUBLISH, and advances expired/oversized counters only after commit. Expiry sweeps batch
  up to 64 expired retained entries or offline client queues per transaction and skip
  commits for unchanged batches.
- Multi-filter SUBSCRIBE snapshots the session route set once before retained delivery.
  Retained delivery handles at most 64 matched messages per action batch, committing that
  batch's outbound exchanges before its PUBLISH frames. Bulk cleanup of a client's
  inbound/outbound rows and of oversized restored outbound records uses one transaction
  per call and skips empty clears.
- Candidates are rechecked inside write transactions, preserving replacements and queue
  updates committed after an initial scan; failed commits roll back the batch. The
  borrowed-slice value wrapper preserves the legacy `Vec<u8>` table type name and disk
  encoding, so existing databases remain compatible and store traits/public APIs stay
  unchanged.

### 3. Client local persistence

The optional client store is independent from broker redb. Configure
`ClientConfig::persistence_path(path)` in Rust or `persistence_path` on
`pyrs_mqtt.Client`/`AsyncClient` in Python (keyword-only alongside `clean_start`).

- The store is a versioned, checksummed file written with atomic replacement. It saves
  acknowledged subscriptions (complete options), offline publications, outbound QoS 1/2
  exchanges with packet ID/phase/order, inbound QoS 2 exchanges, and the MQTT 5
  Assigned Client Identifier received when the configured client ID is empty. Reconnects
  and restarts reuse that assigned identity so the broker session can resume with
  `clean_start=false`.
- On restart, unacknowledged/queued publications replay in original order and
  acknowledged exchanges are removed from disk before publication completion is reported.
  When CONNACK reports no session (`session_present=false`), persisted outbound exchanges
  return to the front of the offline queue in original order in one checkpoint and stale
  inbound exchanges are cleared, keeping accepted messages beyond the new send window
  durable; saved subscriptions are re-subscribed automatically. When the broker retains
  the session, exchanges resume without resubscribing.
- The file is bound to client ID, broker URI, username, and protocol version. A corrupt
  file, foreign identity, or concurrently active use of the same path fails initialization
  before network access and leaves existing bytes untouched. `clean_start=true` clears
  saved state, including the remembered assigned identifier; persisted files never contain
  the password. Opening the store holds an OS
  advisory lock on a sibling `<path>.lock` file for the lifetime of the client, so another
  process using the same path fails with `WouldBlock`; the lock is released on close or
  process crash. The lock file remains on disk and is intentionally not deleted.
- Writes use a same-directory temporary file, `sync_all`, and atomic rename. A process crash
  before rename preserves the previous committed file; a process crash after rename keeps
  the new file. The next open removes stale `<path>.tmp-*` files while holding the
  exclusive lock.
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

- `redb_stores_survive_restart`, `tests/persistence.rs` and the CLI
  `cargo test --locked -p rs-mqtt-cli --features redb-store --test persistence` cases
  write, abort/kill or reopen a broker and verify committed sessions, retained values,
  offline queues, QoS 1/2 handshake phases, ordering, DUP and cleanup.
  `scripts/persistent_ack.py` with `--subscribers N` and `--online-subscribers N`
  exercises multi-receiver acknowledgment and replay probes on Linux.
- `store_redb::tests` injects backend `StorageFull` writes, corrupt records and commit
  failures across session, offline, outbound, inbound and retained tables and verifies
  rollback/reopen. `store_redb::tests::{offline, exchanges}`,
  `store_redb::retained::tests` and
  `actor::tests::{publish_batch, subscribe_batch, offline_batch, retained_quota, packet_size::redb}`
  cover incremental metadata, lazy legacy migration, single-commit publication, delivery,
  expiry and cleanup batches, unchanged-batch skips, revalidation races and quota refusals.
  `actor::tests::lifecycle_races` covers stale expiry/replacement races;
  `message_expiry_background_purge` covers sweep metrics. Client persistence tests cover
  cross-process lock exclusion, process abort before sync/rename preserving the previous
  file, process abort after rename keeping the new file, stale temp cleanup and crash lock
  release (`open_enforces_exclusive_lock_across_processes`,
  `process_crash_at_write_stages_preserves_atomic_state_and_releases_lock`). Assigned
  client identifier round-trip, clean-start clearing, rollback and legacy-store migration
  are covered by `assigned_client_id_round_trips_and_rolls_back_on_save_failure`,
  `legacy_v2_store_loads_without_assigned_id_and_migrates`,
  `persisted_assigned_client_identifier_is_reused_after_restart` and
  `clean_start_clears_persisted_assigned_client_identifier`.
- Compatibility: legacy PUBLISH-only exchanges remain readable but cannot recover missing
  phase/order; legacy single-blob offline queues migrate lazily; sessions without a stored
  principal are not restored, and nonempty legacy `queued_outbound` requires explicit
  migration. Earlier local store format files load without an assigned client identifier
  and are rewritten in the current format on open. Client reconnect state is memory-only
  unless `persistence_path` is configured.
- Limits: these checks do not prove cross-recipient transaction atomicity for memory or
  custom stores, every crash instruction point, physical filesystem exhaustion or
  SLO-scale durable throughput. Built-in redb batches run through bounded off-thread work;
  reference-hardware latency still needs measurement.

### Related

- [Architecture](../explanation/architecture.md): `SessionStore`, `MessageStore`, and `RetainedStore`.
- [Conformance](../explanation/conformance.md): persistence and crash replay regression tests.
