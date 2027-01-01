---
title: "Interoperability"
description: "Broker and client interoperability matrix, regression baseline, external tool checks, and public broker results."
tags:
  - docs
status: new
---

## Interoperability

> Regression coverage includes QoS boundaries, malicious packets, partial/coalesced
> frames, and abnormal disconnects. Local loopback tests, historical external-tool
> results, and unverified combinations are distinguished below.

### 0.1.0 capability matrix

Results cover the scenarios below on local mqtt-rs and Mosquitto brokers. A dash means the protocol version has no such field.

| Scenario | 3.1 | 3.1.1 | 5.0 | Evidence |
| --- | --- | --- | --- | --- |
| Bidirectional QoS 0/1/2 over TCP, TLS, WS and WSS | Pass | Pass | Pass | `interop_live.py`, Rust and Paho |
| Retained publish and readback on subscribe over TCP | Pass | Pass | Pass | `interop_matrix.py`, both publish directions |
| QoS 1 Will after abrupt disconnect | Pass | Pass | Pass | `interop_live.py`, persistent session |
| Same-ID offline QoS 2 replay without resubscribing | Pass | Pass | Pass | `interop_live.py`, new Paho connection |
| CONNACK Session Present | — | Pass | Pass | 0 on first connection, 1 on restoration |
| Rust automatic reconnect, offline publish acknowledgment and delivery | Pass | Pass | Pass | `interop_reconnect`, original client instance |
| Content Type, Correlation Data and repeated User Properties | — | — | Pass | `interop_live.py`, all four transports |
| Receive Maximum 1 releases a slot on PUBACK | — | — | Pass | `interop_matrix.py::receive_window` |
| No Local, Retain As Published and Subscription Identifier | — | — | Pass | `interop_live.py::mqtt5_features` |
| Retain Handling 2 suppresses retained delivery on subscribe | — | — | Pass | `interop_live.py::mqtt5_features` |
| Shared subscription fans out each message to one group member | — | — | Pass | `interop_live.py::mqtt5_features`, two members |
| Shared subscription skips retained messages on subscribe | — | — | Pass | `interop_live.py::mqtt5_features` |
| Overlapping subscriptions keep per-subscription No Local and RAP | — | — | Pass | `interop_live.py::mqtt5_features` |
| Client `$SYS` publication is rejected | — | — | Pass | `interop_live.py::mqtt5_features` |
| Client PUBLISH cannot spoof Subscription Identifier | — | — | Pass | `interop_live.py::mqtt5_features` |
| Retained Message Expiry decrements on delivery and expires | — | — | Pass | `interop_live.py::mqtt5_features` |

Local tests also cover topic aliases (`integration/aliases.rs`), shared subscriptions (`test_shared_sub.py`),
ACLs (`acl_file_grants_configured_operations_and_denies_others`) and mutual TLS (`test_tls.py`).
`cargo test --locked -p rs-mqtt-broker --features redb-store --test persistence` passed 22/22 on Windows,
covering database reopen, interruption before a snapshot and QoS 2 handshake recovery.
The Rust client also passed initial MQTT 5 enhanced authentication with Mosquitto. The [persistence guide](../guides/persistence.md) lists fault injection boundaries.
A continuous 24-hour soak, reference hardware SLOs, remote CI and final
cross-platform artifacts still require separate validation.

### 1. Repository regression baseline

Cross-connection/edge tests run with `cargo test --workspace`. The configured
`.github/workflows/ci.yml` `interop-regression` job names/reruns this baseline.

| Baseline | Location | Coverage |
| --- | --- | --- |
| Broker ↔ client QoS 0/1/2 | `crates/mqtt-broker/tests/integration.rs::client_engine_qos_boundary_roundtrip` | QoS 2 subscription, QoS 0/1/2 publications, min QoS delivery, one delivery each, QoS 2 idempotency |
| Client pub/sub round trip | `::client_engine_pub_sub_roundtrip` | Complete QoS 1 path |
| Valid/missing authentication | `::auth_file_accepts_valid_credentials`, `::auth_file_rejects_unauthenticated_connect` | v3 CONNACK `Success` / `BadUserNamePassword`; mTLS covered by 4 pytest cases in `test_tls.py` |
| v5 Receive Maximum/properties | `::v5_connack_receive_maximum_and_props_roundtrip` | Flow control and properties |
| v5 client ↔ broker property fidelity | `::client_engine_v5_properties_roundtrip` | `ClientConfig::protocol_version(V5)`, Content-Type and User Property survive broker fanout |
| Abnormal Will / normal DISCONNECT suppression | `::will_published_on_abnormal_close` | Will boundaries |
| Offline replay, byte cap, DropOld | `::offline_queue_*` | Persistent-session offline behavior |
| Reconnect, reordered ACK, slow consumer, takeover, exactly-once QoS 2 chaos | `::chaos_*` (5) | Abnormal close, disorder, duplicates, overload, contention |
| MQTT 5 reauthentication | `crates/mqtt-broker/tests/integration/authentication/` (13) | CONNACK method confirmation, AUTH method/direction/order validation, multi-round success/rejection, ordinary packet flow and reconnect reset; local TCP only |
| MQTT 5 initial enhanced authentication | `crates/mqtt-broker/tests/integration/enhanced_auth/`, `crates/mqtt-client/src/engine/tests/authentication/` | Binary initial/challenge/final data, client final-proof verification, fresh state on reconnect, concurrent clients and QoS 1 messaging; local Rust broker/client and scripted TCP peers only |
| Retained delivery/deletion | `::retained_*` | New subscription and empty-payload deletion |
| Takeover closes old connection with 0x8E | `::session_takeover_closes_old_connection` | Same-client-ID contention |
| Malicious/malformed packets | `fuzz/fuzz_targets/codec_decode.rs`, proptest | Fuzzing and round-trip properties |

The tests and CI job are configured. The `interop-regression` job also installs Mosquitto 2.x
and Paho and runs `examples/interop_live.py` and `examples/interop_matrix.py` against both
brokers, so cross-broker differential coverage executes on every pull request. EMQX/NanoMQ
and public-broker rows remain manual/local evidence.

### 2. External tools (local WSL checks)

Mosquitto 2.x and Paho run automatically in the CI `interop-regression` job. EMQX, NanoMQ,
and public-broker checks need separate environments; their records below do not establish
automated CI or public-service execution beyond what is stated.

| Pair | Tool | Evidence | Historical status |
| --- | --- | --- | --- |
| Our broker × paho-python TCP | `examples/interop_paho.py::plain_roundtrip` | Subscribe, publish, receive own subscription at QoS 1 | PASS in WSL |
| Our broker × paho-python mqtts | `::tls_roundtrip` | CA verification with CERT_REQUIRED and pub/sub | PASS in WSL |
| Mosquitto 2.x × mqtt-rs × Paho (both directions, all transports) | `examples/interop_live.py` and `examples/interop_matrix.py` in `interop-regression` | QoS 0/1/2, MQTT 3.1/3.1.1/5.0, TCP/TLS/WS/WSS, Will, offline replay, retained deletion, Receive Maximum 1, MQTT 5 rejection 0x87, No Local, Retain As Published, Subscription Identifier, Retain Handling 2, shared subscriptions (including retained suppression), overlapping No Local/RAP options, reserved `$SYS` publish rejection, client Subscription Identifier spoof rejection, retained Message Expiry | Automated CI on `ubuntu-latest`; locally passed with Mosquitto 2.0.18 + Paho 2.2.0 |
| Our broker × mosquitto_pub/sub | `mosquitto_pub` / `_sub` on 18883 | `mosquitto_pub -h 127.0.0.1 -p 18883 -t mqtt-rs/test/hello -m hello-from-mosquitto -q 0`; `mosquitto_sub -h 127.0.0.1 -p 18883 -t mqtt-rs/test/# -q 0 -C 1` received `hello-from-mosquitto` (2026-11-23) | PASS locally, mosquitto 2.1.4 x64 |
| Rust client and Paho × EMQX Enterprise 6.3.3 / NanoMQ 0.25.7 | `examples/interop_external.py` | Local TCP, 2026-12-14 | EMQX 8/8, NanoMQ 6/8 |
| Our clients × public brokers | `test_public_broker.py`, `test_public_transport.py` | TCP, TLS, WS, WSS with the Windows wheel | See public matrix |

On 2026-12-14, all 26 local checks passed with Mosquitto 2.0.18 and Paho Python 2.2.0.
Run `python3 examples/interop_matrix.py target/debug/mqtt` with `mosquitto`, `mosquitto_pub` and
`mosquitto_sub` on PATH and Paho installed. The script starts temporary loopback listeners.

- For MQTT 3.1, 3.1.1 and 5.0 at QoS 0, 1 and 2, `mqtt pub` published to Mosquitto and
  `mosquitto_pub` published to our broker. After each publisher exited, `mosquitto_sub` checked
  topic, payload, QoS and retain flag. `mqtt sub` also read back from Mosquitto using MQTT 3.1.1.
- Without `--wait`, QoS 2 completed successfully or reported Mosquitto's MQTT 5 rejection `0x87` with exit code 4.
- Paho checked MQTT 5 QoS 2 binary data and repeated User Properties over TCP, TLS, WS and WSS,
  with CA verification for TLS and WSS. TCP checks covered MQTT 3.1.1 persistent session replay,
  a Will after an abrupt close and MQTT 5 Receive Maximum 1 with manual PUBACK.

#### Live bidirectional checks

Run from the repository root with the same dependencies and a Mosquitto build with WebSocket support.

```bash
cargo build --locked -p rs-mqtt-cli --bin mqtt
cargo build --locked -p rs-mqtt-client --example interop_peer
python3 examples/interop_live.py target/debug/mqtt target/debug/examples/interop_peer
```

The Rust client and Paho exchanged requests and replies through Mosquitto and mqtt-rs.
Both brokers passed MQTT 3.1, 3.1.1 and 5.0 over TCP, TLS, WS and WSS at QoS 0, 1 and 2
(72 round trips). Both peers checked the topic, binary payload, QoS and retain flag.
MQTT 5 checks included Content Type, Correlation Data and repeated User Properties.
On each broker, five additional TCP checks covered Will delivery and offline QoS 2 replay for all three
versions, retained deletion and MQTT 5 Receive Maximum 1. MQTT 5 also checks No Local, Retain As Published
with a Subscription Identifier, Retain Handling 2, shared subscription distribution across two members
with retained suppression on subscribe, overlapping No Local/RAP option isolation, reserved `$SYS`
publish rejection, client Subscription Identifier spoof rejection, and retained Message Expiry
decrement and expiry. The Paho observer waits for the Will before publishing offline.
MQTT 5 uses a 60-second session expiry. MQTT 3.1 proves recovery by replay without resubscribing.

#### Independent TCP checks

| Local broker | Bidirectional QoS 0/1/2, all three versions | 3.1.1 persistent Will and offline replay | MQTT 5 window of 1, delivery within 5 s of PUBACK | Rust automatic reconnect versions verified |
| --- | --- | --- | --- | --- |
| mqtt-rs | Pass | Pass | Pass | 3.1, 3.1.1, 5.0 |
| Mosquitto 2.0.18 | Pass | Pass | Pass | 3.1, 3.1.1, 5.0 |
| EMQX Enterprise 6.3.3 | Pass | Pass | Pass | 3.1, 3.1.1, 5.0 |
| NanoMQ 0.25.7 | Pass | Will timed out, replay not reached | Timeout | 3.1, 3.1.1, 5.0 |

Build `interop_peer` as above. Start a fresh disposable broker on loopback and substitute its port below.
The tests create persistent sessions with fixed client IDs. Run each suite on a fresh instance.

```bash
cargo build --locked -p rs-mqtt-client --example interop_reconnect
target/debug/examples/interop_reconnect 35951
```

Start another fresh instance for the full external suite.

```bash
python3 examples/interop_external.py 35951 target/debug/examples
```

EMQX and NanoMQ passed three protocol versions at QoS 0/1/2, retained deletion, Paho subscription
restoration and Rust automatic reconnect. The expanded reconnect example passed all 12 broker/version
combinations across the four brokers above. The Rust test cuts a TCP relay after SUBACK, checks
`QueuedOffline`, then verifies reconnect, publication acknowledgment and QoS 2 delivery on the original client.
On NanoMQ, the Paho observer timed out before receiving the Will, so that check never reached offline replay.
With Receive Maximum 1, the second delivery did not arrive within five seconds of PUBACK. Both checks use Paho alone.

Direct MQTT packet tests pinned the Will timeout to NanoMQ 0.25.7 caching the MQTT 3.1.1 persistent
session and skipping the disconnect event that triggers the Will. Changing only Clean Session to 1
restored Will delivery. With the MQTT 5 send window full, NanoMQ cached the second message.
PUBACK released the quota, but delivery waited for the retry timer and arrived 14.4998 seconds
after PUBACK with `DUP=1`. With a window of 2, both messages arrived before the first PUBACK.
The original five-second check still fails, leaving the result at 6/8.

Our broker passes both packet-level cases. `persistent_session_still_publishes_will_on_abnormal_close`
publishes the MQTT 3.1.1 Will after a persistent session closes abnormally, and
`receive_window_drains_queued_delivery_immediately` delivers the queued MQTT 5 message as soon as
PUBACK frees the slot. Will publication runs after the connection loop ends and does not depend on
session caching; the PUBACK handler drains the send queue itself, with the one-second tick only as a fallback.
Both tests were mutation-checked: suppressing the Will for persistent sessions or removing the drain makes them fail.

#### MQTT 5 initial enhanced authentication

The Rust client passed the Mosquitto 2.0.18 `mirror` exchange on loopback. `interop_auth` checks the
reversed binary challenge, sends the upstream fixture response, checks the empty final data and requires
both QoS 1 delivery and PUBACK. This test algorithm covers the initial exchange only. Reauthentication
on an established connection has local regression coverage.

On Linux, use Mosquitto 2.0.18 with its development headers and a checkout of the matching upstream tag.
Set `MOSQ_SRC` to that checkout. Run these commands from the mqtt-rs root in a shell with a fresh temporary directory.

```bash
fixture=$(mktemp -d)
cc -shared -fPIC "$MOSQ_SRC/test/broker/c/auth_plugin_extended_multiple.c" -o "$fixture/mirror.so"
printf 'topic readwrite interop/auth\n' > "$fixture/acl"
printf 'listener 35953 127.0.0.1\nallow_anonymous true\nplugin %s/mirror.so\nacl_file %s/acl\n' \
    "$fixture" "$fixture" > "$fixture/broker.conf"
mosquitto -v -c "$fixture/broker.conf"
```

Run `cargo run --locked -p rs-mqtt-client --example interop_auth -- 35953` in a second terminal,
then stop the temporary broker. Use the fixture only on loopback.

#### Public broker matrix

Public brokers are covered by `crates/mqtt-py/tests/test_public_broker.py` (TCP) and
`test_public_transport.py` (TLS, WS, WSS):

```bash
MQTT_PUBLIC_TESTS=1 python -m pytest crates/mqtt-py/tests/test_public_broker.py \
    crates/mqtt-py/tests/test_public_transport.py
```

All 72 cases passed in one Windows run on 2026-12-14 (414.22 s). Each endpoint covers three protocol versions and sync/async clients,
with bidirectional QoS 0/1/2 checks. Both clients wait up to 30 seconds for CONNACK before subscribing.

| Broker | TCP | TLS | WS | WSS |
| --- | --- | --- | --- | --- |
| `test.mosquitto.org` | 1883 | 8886 | 8080 | 8081 `/mqtt` |
| `broker.hivemq.com` | 1883 | 8883 | 8000 `/mqtt` | 8884 `/mqtt` |
| `broker.emqx.io` | 1883 | 8883 | 8083 `/mqtt` | 8084 `/mqtt` |

`MQTT_PUBLIC_BROKERS` and `MQTT_PUBLIC_TRANSPORTS` replace the TCP and other transport lists respectively
with comma-separated URIs. Mosquitto uses a public CA on 8886. Port 8883 requires the operator's CA via `tls_set`.

Outbound TLS without a custom CA verifies against the bundled Mozilla roots (`webpki-roots`).
A custom `ca_pem` replaces that store, and an empty `ca_pem` is still a configuration error, so
certificate validation is never disabled. `client_without_ca_trusts_bundled_public_roots` pins the
default store.

### 3. Regression discipline

- Add a closed-loop integration test and update this table in the same PR as new cross-connection semantics.
- OASIS specifies protocol behavior. Check source/record an ADR when docs or reference implementations disagree;
  external-tool behavior does not replace the specification.
- Fuzz/property/chaos coverage continuously exercises malicious packets, partial/coalesced frames,
  and abnormal disconnects; continuous local fuzz runs use `scripts/longrun.py`
  as described in the [conformance map](conformance.md#continuous-local-fuzz-and-soak).
