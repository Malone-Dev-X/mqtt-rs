---
title: "Shared Subscriptions"
description: "Balance workload with MQTT shared subscriptions using $share/{group}/{filter} and round-robin member selection."
tags:
  - docs
status: new
---

## Shared Subscriptions

`$share/{group}/{filter}` turns subscribers into a load-balancing group: **one member**
receives each message. Use it for work queues and horizontal scaling instead of
broadcasting every job. Both the broker subscription path and router selection are implemented.

### CLI usage

```bash
# Three workers in group workers, each in its own terminal
./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 'jobs' --shared workers --count 1
./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 'jobs' --shared workers --count 1
./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 'jobs' --shared workers --count 1

# Each job goes to one worker (round-robin)
./target/debug/mqtt pub -u mqtt://127.0.0.1:1883 jobs task-N --qos 1
```

- The default strategy is fair **round-robin**. `Router::new(SharedStrategy::Sticky)`
  hashes the topic to a stable member to preserve topic affinity and ordering.
- Ordinary and shared subscriptions coexist: one member per `$share/...` group,
  plus full fanout for ordinary filters.
- Python can send the wire filter unchanged: `subscribe('$share/workers/jobs', {'qos': 1})`.

### Semantics

- Group selection is not an end-to-end exactly-once guarantee; shared state can be lost on broker restart (ADR-0003).
- Persistent sessions restore shared subscriptions; `restore_subscriptions` retains `shared_group`.

### Related

- [Conformance](../explanation/conformance.md): `share_group_round_robin_picks_one` and the broker path.
- [API and examples](../api/rust.md): `examples/python/pub_sub_shared.py`.
