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

### Release reproduction

```bash
cargo build --release -p rs-mqtt-cli
# On 8C/16G reference hardware
./target/release/mqtt.exe bench -u mqtt://127.0.0.1:1883 \
  --connections 1000 --rate 10000 --duration 60 --qos 0 --payload-size 1024 --fanout 1
```
