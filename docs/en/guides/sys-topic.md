---
title: "$SYS Topics"
description: "Observe mqtt-rs broker connections, messages, and byte counters through $SYS system topics."
tags:
  - docs
status: new
---

## `$SYS` Topics

The broker periodically publishes system metrics to `$SYS/#` for MQTT 3.1/3.1.1/5.0
(A4). Subscribe explicitly to `$SYS/#` to receive them.

### Available topics

| Topic | Meaning |
| --- | --- |
| `$SYS/broker/connections` | Current active connections |
| `$SYS/broker/messages/received` | Cumulative received messages |
| `$SYS/broker/messages/sent` | Cumulative sent messages |
| `$SYS/broker/bytes/received` | Cumulative received bytes |
| `$SYS/broker/bytes/sent` | Cumulative sent bytes |

### Prometheus endpoint

Configure `ops_listen` in TOML or pass `--ops-listen <ADDR>` to expose these counters on
the optional HTTP operations endpoint. `GET /metrics` returns Prometheus text format
including the same live `$SYS` values and recorded `mqtt_*` series (labels preserved):

| `$SYS` topic | Prometheus sample |
| --- | --- |
| `$SYS/broker/connections` | `mqtt_sys_connections` (gauge) |
| `$SYS/broker/messages/received` | `mqtt_sys_messages_received_total` |
| `$SYS/broker/messages/sent` | `mqtt_sys_messages_sent_total` |
| `$SYS/broker/bytes/received` | `mqtt_sys_bytes_received_total` |
| `$SYS/broker/bytes/sent` | `mqtt_sys_bytes_sent_total` |

The metrics endpoint reads live broker state, whereas `$SYS` messages are published on the
periodic system-topic interval. The operations endpoint is disabled by default; configure
`ops_auth_token_file` to require Bearer authentication on `/metrics` and other paths, and
`ops_tls_cert`/`ops_tls_key` for HTTPS. It also serves `/healthz`, `/readyz`, authenticated
`/api/v1` management routes, and optional native `[otlp]` export; see
[operations](../guides/operations.md), [configuration](../guides/configuration.md), and
[architecture](../explanation/architecture.md#observability).

### Subscribe

```bash
./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 '$SYS/#' --count 5
# Language-invariant sample message output:
# $SYS/broker/connections 1
# $SYS/broker/messages/received 12
# ...
```

- Leading wildcards do not match `$` topics: `#` and `+/...` exclude `$SYS/...`.
  This follows the OASIS system-topic isolation rule.
- `$SYS` is reserved for the broker: client PUBLISH and Will messages whose topic
  starts with `$SYS` are rejected. MQTT 5 returns PUBACK/PUBREC `NotAuthorized`;
  MQTT 3 completes the acknowledgement handshake without delivery. Rejected
  publications are not routed, queued, or retained.
- `system_topic_loop` samples/publishes on the configured interval associated with
  `expiry_sweep_interval`; it delivers online and does not queue offline metrics.

### Implementation

`crates/mqtt-broker/src/sys_topic.rs` owns path constants and the publishing loop.
Four atomic counters in `broker_shared` count ACL-accepted application messages
(including Wills) and successfully written PUBLISH packets (including system topics
and replay). Queue admission attempts do not count as sends. Bytes mean payload
bytes, excluding MQTT headers and transport frames. Sent does not mean acknowledged;
see the precise [metric boundaries](../explanation/architecture.md#observability).

### Related

- [Architecture](../explanation/architecture.md): observability and required metrics.
- [Conformance](../explanation/conformance.md): A4 `$SYS` topics.
