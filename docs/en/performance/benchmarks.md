---
title: "Benchmarks"
description: "Measure throughput and latency with mqtt bench, multi-process workloads, CodSpeed/Divan microbenchmarks, and pytest-codspeed."
tags:
  - docs
status: new
---

## Benchmarks

Measure throughput/latency and detect router/codec hot-path regressions. State the
measurement environment. Reference-hardware SLOs remain **unverified** where no
matching measurement exists; historical samples below are not fresh measurements.

### 1. Simple benchmark

```bash
cargo build -p rs-mqtt-cli
./target/debug/mqtt broker --listen mqtt://127.0.0.1:18845 -q &   # Terminal 1

./target/debug/mqtt bench -u mqtt://127.0.0.1:18845 \
  --connections 5 --rate 500 --duration 3 --qos 1 --payload-size 1024 --fanout 5
```

`--connections` is publisher connections; `--rate` is messages/second;
`--duration` is seconds. Other controls are `--qos`, `--payload-size`,
`--subscribers` (subscriber connections), and `--fanout` (delivery targets per
publication). Every subscriber receives each publication, so effective fanout equals
the effective subscriber count: positive `--subscribers` wins; otherwise positive
`--fanout` sets the subscriber count; otherwise subscribers default to `connections`.
Expected delivery is `published × subscribers`. Supplying positive `--subscribers`
and `--fanout` values that differ is a usage error (exit code 2) before connecting or
spawning workers.

Each worker waits for all its initial SUBACKs before connecting publishers.
Worker 0 publishes to `bench/x`. Other workers use `bench/w{worker}/x` in fixed-topic mode.
Each worker divides `--rate` evenly, assigning one extra message per second to each of the
first few connections until the remainder is exhausted. Connections with zero share stay idle.
The first message is due after one interval. Only ticks before the deadline count.

Each publisher's wakeup interval follows its share of the requested rate, with a
500-microsecond minimum interval. Low-rate connections sleep between sends;
elapsed time determines how many messages are due. After a delay each wake sends
at most 20 ms of the connection's budget, rounded up to a whole message. Recovery
wakes are scheduled at least half a period apart, with a 500-microsecond minimum.
Outstanding messages remain due until the original deadline.

Each publisher starts its `--duration` timer after its connection is confirmed.
Once the last publisher in a worker finishes, that worker gives all its subscribers
one shared two-second window to receive outstanding messages. It then stops any
remaining subscriber tasks before recording the final counters.

Historical debug sample; these machine-report labels/numbers are language invariant:

```text
connections: 5    fanout: 5    qos: 1    payload: 1024 bytes
rate/target: 500/s   duration: 3s
published: 1498   delivered: 7490   dropped: 0
throughput: 499.3 msg/s   p50: 0.09 ms   p99: 0.27 ms
```

- Compare `delivered` with `published × subscribers` using the raw counts. The percentage
  rounds to one decimal place. `dropped` counts failed publish calls, so a zero value
  alone cannot establish that every QoS 0 message reached a subscriber.
- p99 measures successful `publish()` call duration. The timer ends before waiting for a broker acknowledgment or subscriber delivery.
- This was **debug, one development machine, 5 connections**. Do not extrapolate it to release or 8C/16G SLOs.

??? note "Parameter reminder"

    Set `--connections`, `--rate`, `--duration`, `--qos`, `--payload-size`,
    `--fanout`, and `--subscribers` explicitly when comparing runs. If both
    `--subscribers` and `--fanout` are positive, they must be equal.

### 2.–3. Random and multi-process workloads

=== "Random workload (`--generate`)"

    Each publication uses a random topic and payload (dependency-free `Xorshift`
    PRNG) to avoid deterministic cache/deduplication effects.

    ```bash
    ./target/debug/mqtt bench -u mqtt://127.0.0.1:18845 --generate \
      --rate 500 --duration 3 --qos 1
    # Invariant report label: payload: 1024 bytes (random)
    ```

=== "Multiple processes (`--processes N`)"

    The parent starts N workers, each with `--processes 1`, checks every exit
    status, and merges their reports for real cross-process publisher concurrency.

    ```bash
    ./target/debug/mqtt bench -u mqtt://127.0.0.1:18845 --connections 5 \
      --rate 500 --duration 3 --qos 1 --fanout 5 --processes 2
    # Invariant labels: bench merged (multi-process), processes: 2, published_total:
    ```

### 4. CodSpeed benchmarks (`codspeed`)

Deterministic CPU microbenchmarks are measured by CodSpeed using simulation mode, so
results are stable and attributable to individual functions. Network I/O, system calls,
disk writes and wall-clock soak behavior stay in the manual diagnostics below.

#### Rust (Divan compatibility layer)

Rust benchmarks use `divan` from `codspeed-divan-compat` under each crate's `benches/`
directory:

- `crates/mqtt-codec/benches/codec.rs`: PUBLISH V5 encode, decode and encoded-length
  preflight with a 1 KiB payload and User Property.
- `crates/mqtt-router/benches/router.rs`: matching with 1000 × 3 subscriptions and
  shared-group round-robin selection with 64 groups × 4 members.
- `crates/mqtt-broker/benches/retained.rs`: in-memory retained store matching
  (`none`/`exact`/`wildcard`/`all`) and admission checks for 1000 entries.
- `crates/mqtt-session/benches/session.rs`: 54 identities from 3 protocol versions ×
  3 QoS levels × 2 property-heavy variants (`variant2`/`variant3`) ×
  `validate_outbound`/`can_accept`/complete send/ACK `cycle`. Variant 3 queues
  QoS 1/2 behind a blocker and includes ACK release; QoS 0 sends immediately.

Files use `harness = false`; inputs are constructed outside the timed closure and
results are consumed/returned. Build and run locally:

```bash
cargo codspeed build
cargo codspeed run
```

#### Python (`pytest-codspeed`)

The optional `benchmark` extra adds `pytest-codspeed` without changing the functional
`test` extra or default `testpaths`. The suite under `crates/mqtt-py/benchmarks/`
measures binding-layer CPU paths only (`pyrs_mqtt.Message` construction, property
conversion, `bytes()` copy and property access), without a broker or network:

```bash
uv pip install --python <venv-python> -r crates/mqtt-py/pyproject.toml --extra benchmark
<codspeed-env-python> -m pytest crates/mqtt-py/benchmarks --codspeed
```

Build and install the wheel before running the benchmarks; see the [releasing guide](../guides/releasing.md)
for wheel builds and `crates/mqtt-py/README.md` for Python usage.

#### CI and manual diagnostics

`.github/workflows/codspeed.yml` runs Rust and Python simulation jobs through
`CodSpeedHQ/action@v5`; `ci.yml` no longer runs the old `perf_gate` example. On a local
checkout without a configured Git remote, CodSpeed CLI runs upload to the local-runs
project rather than a repository dashboard.

These Rust-first tools remain manual diagnostics and are not CodSpeed benchmarks:

- `mqtt bench` (simple/random/multi-process/receiver-timestamp `--e2e` load with
  throughput and p50/p99), `scripts/bench-regress.ps1`, `scripts/persistent_ack.py`
  and the reproducible 8C/16G comparison harness `scripts/benchmark_matrix.py`
  (50k connections, QoS1 end-to-end, 24h soak across mqtt-rs/Mosquitto/NanoMQ):
  network load/SLO observations.
- `cargo run --release -p rs-mqtt-broker --example soak`: pure-engine soak invariants
  (no leaks, bounded session state); keeps 100k messages × 400 subscribers.
- `crates/mqtt-broker/examples/retained_perf.rs`: redb disk observations.
- `crates/mqtt-broker/examples/offline_perf.rs`: redb offline-queue fill/replay observations.
- `crates/mqtt-session/examples/outbound_perf.rs`: complete 108-group walltime matrix.

#### Retained-store observations

Build the dependency-free retained workload with the existing redb feature:

```bash
cargo build --release --locked -p rs-mqtt-broker --features redb-store --example retained_perf
target/release/examples/retained_perf 1000 16384 100
```

Positional arguments are record count, payload bytes and rounds per operation
(defaults: 1000, 16384, 30). The example reports no/exact/wildcard/all matches and
an unlimited-quota admission check. Opening and population are reported separately
as `preparation_ns`; operation results are average walltime in `ns_per_op`, not
P99. Run each workload at least three times and report the median and range.
Cover counts 0/1/1000/10000 and empty/small/large payloads.

An optional fourth argument is a disposable database path, retained after exit.
An existing file is reused without population; always use the same count, payload
and property mode for that file. A fifth argument `properties` enables a content
type property (`empty` is the default). Do not use application databases.
Reuse one prepared database when alternating candidate and control binaries;
report process order, CPU affinity and unexplained dispersion rather than treating
a single favorable run as a speedup.

Quota acceptance/rejection, replacement and deletion have a separate manual
in-memory-backend observation test with empty/nonempty properties and 1/1000
entries. Setup and deletion-restoration are excluded; replacement includes the
message clone. Current redb quota checks read transactional `retained_usage`
metadata instead of scanning every retained record; legacy databases backfill it on
open or first write, and internal raw retained writes invalidate it. `matching`/`list`
still scan all records. This is not persistent-disk latency and has no timing threshold:

```bash
cargo test --release --locked -p rs-mqtt-broker --features redb-store retained_quota_walltime_workloads -- --ignored --nocapture
```

These manual workloads supplement, not replace, the CodSpeed Rust retained benchmark
and correctness tests. No authentication or elevated privileges are required.

#### Offline-queue observations

Build the dependency-free offline fill/replay workload with the redb feature:

```bash
cargo build --release --locked -p rs-mqtt-broker --features redb-store --example offline_perf
target/release/examples/offline_perf 1000 1024 1
```

Positional arguments are queue entries per round, payload bytes and rounds (defaults:
1000, 1024, 1). Each round fills a disposable redb queue from empty and drains it
through `next_offline`/`promote_offline`. Output reports `open_ns`, average
`offline.fill ns_per_op` and `offline.replay ns_per_op`; clearing between rounds is
excluded from fill/replay timing. Run at least three times, keep payloads/topics
consistent and do not use application databases. The built-in redb backend stores
per-client queue metadata plus one row per entry instead of rewriting the whole queue
blob; legacy single-blob queues migrate lazily on the next write or purge. This is a
manual walltime diagnostic, not persistent-disk latency or a timing threshold.

#### Session outbound observations

```bash
cargo build --release --locked -p rs-mqtt-session --example outbound_perf
target/release/examples/outbound_perf 1000000
```

The optional positive argument is iterations per group (default 100000).
The fixed 108-group matrix covers three protocol versions, three QoS levels and
four message variants through public `validate`/`accept` preflight and complete
send/ACK `cycle` operations. Variants use 0/1 KiB/64 KiB payloads, 0/1/16 user
properties, short/long topics and MQTT 5 aliases. Variant 3 queues QoS1/2 behind
a blocking exchange and includes its ACK release; QoS0 sends immediately.

Preparation and 1000 warmup cycles are excluded. Timed cycles include cloning,
action checks, disposal and ACK handling, not network I/O or durable writes.
Each line reports total `ns` and `iterations`; divide for average walltime, not
P99. Preserve identical workload source, build settings, iteration counts and
CPU affinity; alternate baseline/candidate order for at least five runs and
report raw values, medians and ranges. Extend short groups before interpreting
differences; unchanged public preflight groups are regression controls.

### 5. SLO status

| Metric | Target (8C/16G, 1KiB) | Local environment | Status |
| --- | --- | --- | --- |
| ≥50,000 connections stable for 30min | 50k×30min | 5–20 connections (debug) | Unverified; no reference hardware |
| QoS 0 ≥100,000 msg/s | 100k | ~10.5k msg/s (release, one machine) | Target not met locally |
| 24h RSS drift <5% / fd leaks=0 | — | Not run | Unverified |

### Related

- [Benchmark report](report.md): environments, original figures, and reproduction commands.
- [Conformance](../explanation/conformance.md): multi-process gate and unverified SLOs.
