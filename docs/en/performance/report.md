---
title: "Benchmark Report"
description: "Historical local benchmark figures, metric definitions, SLO targets, and unverified conditions."
tags:
  - docs
status: new
---

## Benchmark Report

!!! note "Historical local measurements"
    Figures are **historical local measurements** on the dates shown, with
    reproduction commands. Reference-hardware SLOs remain unverified in this environment.

### Metric definitions

$$
\text{throughput} = \frac{\text{published}}{\text{duration}}
$$

`duration` is the measurement window. Fanout changes expected delivery:

$$
\text{expected\_delivered} = \text{published} \times \text{fanout}
$$

See [benchmarking](benchmarks.md) for commands and parameters.

### Environment

- One Windows development machine, not the 8C/16G reference hardware.
- `cargo build`, debug profile with `-C debug-assertions`.
- Repository-built `mqtt broker`.
- Tokio multi-thread runtime; each Python client owns a background-thread runtime.

### Reproduction

```bash
cargo build -p rs-mqtt-cli
# Terminal 1
./target/debug/mqtt.exe broker --listen mqtt://127.0.0.1:18845 -q
# Terminal 2
./target/debug/mqtt.exe bench -u mqtt://127.0.0.1:18845 \
  --connections 5 --rate 500 --duration 3 --qos 1 --payload-size 1024 --fanout 5
```

Random topics/payloads with `--generate` avoid deterministic caching/deduplication effects:

```bash
./target/debug/mqtt.exe bench -u mqtt://127.0.0.1:18845 --generate \
  --rate 500 --duration 3 --qos 1
# Invariant report label: payload:       1024 bytes (random)
```

### Original debug output (2026-12-25)

The following original-language record is reproduced unchanged, including its
Chinese annotation. It is evidence, not localized runtime output.

```text
== bench report ==
connections:   5
subscribers:   5 (actual: 5)
fanout:        5
qos:           1
payload:       1024 bytes
rate/target:   500/s
duration:      3s

published:     1495
delivered:     7475  (100.0% of 7475 expected)
dropped:       0
throughput:    498.3 msg/s
latency samples: 1495/1495
p50 latency:   0.08 ms
p99 latency:   0.26 ms
rss:           unavailable
rss (broker WorkingSet64): idle 15,794,176 B（PID 47712，2026-12-25），after-bench 20,553,728 B（PID 47712）
```

The RSS annotation records Windows WorkingSet64 measured with PowerShell
`Get-Process -Name mqtt | Select-Object Id, WorkingSet64`: idle 15,794,176 B (PID 47712,
2026-12-25), after-bench 20,553,728 B (PID 47712).

### Interpretation

- 500/s × 3s targets 1500; 1495 were published, approximately the target with a five-message window-boundary difference.
- 7475 = 1495 × 5 deliveries; dropped 0 indicates complete QoS 1 fanout. The bench report marked 100.0% of expected deliveries.
- The p99 sample of 0.26 ms measures publisher-side work through `publish()` return. It does not establish PUBACK round-trip latency.
- **Debug, one machine, 5 connections** does not establish release/8C16G performance.

### Persistent publisher acknowledgments

On 2026-12-25, a WSL2 loopback run on its native Linux filesystem used a release broker with redb, MQTT 3.1.1,
one persistent publisher and one offline persistent subscriber. Each round used
a fresh database and 128 sequential 1024-byte payloads. Timing started at PUBLISH
send and ended at PUBACK for QoS 1 or PUBCOMP for QoS 2. The two runs per QoS
had p99 values of 4.023 and 4.328 ms for QoS 1, and 3.805 and 4.689 ms for QoS 2.
After each restart the subscriber resumed its session and received all 128 payloads
in order. Replay time was excluded. The single outstanding publication limits
this measurement to serial acknowledgment latency.

To reproduce the workload on Linux, use a new output directory on the filesystem under test
(the 2026-12-25 run used `/tmp` on the WSL2 native Linux filesystem).

```bash
cargo build --locked --release -p rs-mqtt-cli --features redb-store
python3 scripts/persistent_ack.py --cli target/release/mqtt --output /tmp/ack-run
```

The probe copies the binary, verifies its SHA-256 before and after four rounds (QoS 1, 2, 2, 1),
and saves raw nanosecond samples in each round's `samples.json`. It checks Session Present,
ordered replay and acknowledgments, then restarts again and checks for unexpected deliveries
through PINGRESP. Only `status` equal to `passed` in `result.json` confirms all four rounds.
The probe reports latency and serial rate without imposing a hardware-specific threshold.

`--subscribers N` and `--online-subscribers N` add N offline persistent receivers and
N persistent receivers connected during publishing to each round. Each offline receiver
must replay all 128 payloads in order after restart, each online receiver must acknowledge
the full stream, and all persistent sessions must drain with no extra delivery.

#### Bounded-concurrency acknowledgments

`scripts/persistent_ack.py --in-flight N` keeps up to N publications in flight on the same
redb broker instead of one. Each of the four QoS 1, 2, 2, 1 rounds still times all 128
1024-byte payloads to their final PUBACK or PUBCOMP, then restarts and confirms ordered
replay. On the 2026-12-25 WSL2 loopback native-filesystem run with a release build, sustained
rates were:

| In flight | QoS 1 | QoS 2 |
| --- | --- | --- |
| 1 (serial) | 501–531 msg/s | 469–543 msg/s |
| 4 | 424–431 | 418–422 |
| 8 | 463–510 | 461–477 |
| 16 | 483–529 | 441–486 |

All windows remained roughly 418–543 msg/s; deeper windows did not improve the sustained
rate over serial in this run, showing the durable write path, not publisher pipelining, is
the limiting factor at 1 KiB. These are loopback relative measurements, not a
reference-hardware SLO pass.

```bash
python3 scripts/persistent_ack.py --cli target/release/mqtt --output /tmp/ack-run --in-flight 16
```

### SLO status

| SLO | Target (8C/16G, 1KiB) | Local historical measurement | Status |
| --- | --- | --- | --- |
| ≥50,000 connections stable for 30min | 50k × 30min | 5–20 connections (debug) | **Unverified**, no reference hardware |
| QoS 0 ≥100,000 msg/s | 100k | `target/release/mqtt.exe bench -u mqtt://127.0.0.1:18845 --connections 20 --subscribers 20 --fanout 20 --rate 25000 --duration 5 --qos 0 --payload-size 1024`: published 124,980; **24,996.0 msg/s**; 20 subscriber copies: delivered 1,288,007 (51.5% of 2,499,600 = published × 20 expected); dropped 0 (2026-12-25; explicit topology for the recorded run). With the current CLI, omitting `--fanout` or setting it equal to `--subscribers` uses the same expectation; `--fanout 1` alone selects one subscriber and expects `published × 1`. | **Not met locally**; reproduce on reference hardware |
| QoS 1 end-to-end ≥20,000 msg/s, P99 ≤50ms @10k | 20k / 50ms | Publisher p99 0.26ms (2026-12-25 debug), not end-to-end. The 24,996.0 msg/s QoS 0 release figure is also not the QoS 1 end-to-end SLO measurement | **Unverified**, requires reference hardware |
| 24h RSS drift <5%, fd leaks=0 | — | No 24h run | **Unverified** |

!!! warning "Validation discipline"

    Reproduce SLOs on 8C/16G reference hardware with a release build. This
    environment lacks that hardware. Root `Cargo.toml` `[profile.release]`
    is the authority for current optimization settings.

### Release reproduction and reference-hardware matrix

`scripts/benchmark_matrix.py` builds, runs, and records the same `mqtt bench`
load generator against `mqtt-rs`, Mosquitto, and NanoMQ on ports `18845`,
`18846`, and `18847`. Its default matrix is:

| Case | Connections | Subscribers | Rate | Duration | QoS | Evidence |
|---|---|---|---|---|---|---|
| `qos0-slo` | 20 | 1 | 100000/s | 10s | 0 | `delivered` vs `published × subscribers` |
| `connections-50k` | 50000 | 0 | hold | 1800s | 0 | `verified_connections`, `held_seconds` |
| `qos1-e2e` | 1000 | 1 | 10000/s | 60s | 1 | `--e2e`, `pubacks`, `e2e p99 latency` |
| `qos1-throughput` | 1000 | 1 | 50000/s | 60s | 1 | `--e2e`, `pubacks`, `e2e p99 latency` |
| `soak-24h` | 1000 | 1 | 10000/s | 86400s | 1 | `--e2e`, continuous samples and counts |

Prepare an 8C/16G reference host before running:

- Build a release CLI (`cargo build --release --locked -p rs-mqtt-cli`); install
  Mosquitto and NanoMQ separately when comparing all three targets.
- Use 8 logical CPU cores and 16 GiB RAM with no competing load. On Linux raise
  `ulimit -n` to at least 100,010 for 50,000-client cases, verify free local ports,
  and record kernel/CPU/memory, git commit, executable SHA-256 and broker versions.
- The broker and load generator share the host over loopback. Keep ports
  `18845`, `18846`, and `18847` free; the harness binds each target on its port.

```bash
cargo build --release --locked -p rs-mqtt-cli
uv run --no-project python scripts/benchmark_matrix.py --list
uv run --no-project python scripts/benchmark_matrix.py --dry-run
uv run --no-project python scripts/benchmark_matrix.py --run \
  --target mqtt-rs --case all --mqtt target/release/mqtt \
  --output target/reference-bench/8c16g
# All targets require mosquitto and nanomq executables on PATH:
uv run --no-project python scripts/benchmark_matrix.py --run \
  --target all --case all --mqtt target/release/mqtt \
  --output target/reference-bench/8c16g-all
```

`--dry-run` prints the generated broker configs, start commands, shared bench
commands and metric definitions without starting a broker. `--run` creates one
directory per target/case under the output root with `result.json`, `broker.log`,
`bench.stdout.log`, `bench.stderr.log`, `metrics.jsonl`, and top-level
`environment.json`, `manifest.json`, and `summary.json`. On Linux the sampler
records broker RSS and open descriptors; on other hosts those sample fields are
`null` and must not be treated as a resource-leak result.

`connections-50k` creates 50,000 publisher connections, synchronizes them after
CONNACK, then holds them for 1800 seconds and reports `verified_connections` and
`held_seconds`. QoS1 cases add `--e2e`: the payload carries a same-host send
timestamp and subscribers report receiver-observed `e2e p50/p99 latency`; the
publisher's `p50/p99 latency` lines remain publish-call latency and are not an
end-to-end claim. `pubacks` counts QoS1 PUBACK completions and is checked against
`delivered`. `--e2e` requires `--qos 1`, `--processes 1`, and a payload of at
least 8 bytes. `--smoke` scales all cases down for a real-broker harness check;
smoke numbers are not reference-hardware results.

Reference-hardware results remain **unverified** until this matrix is run on the
8C/16G host. CodSpeed CPU simulation results are not end-to-end or soak evidence.
Inspect `summary.json` for `status: "failed"` or failed evidence checks before
reporting any conclusion.
