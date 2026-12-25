---
title: "Changelog"
description: "Notable changes in mqtt-rs, including the 0.1.0 release candidate summary and links to the repository changelog."
tags:
  - docs
status: new
---

## Changelog

`0.1.0` is the first release candidate; no public release tag has been created.
The complete itemized history is maintained in the repository
[CHANGELOG.md](https://github.com/Malone-Dev-X/mqtt-rs/blob/main/CHANGELOG.md).

### 0.1.0 — Release Candidate

#### MQTT 5 enhanced authentication

- **Pre-1.0 source break:** `Authenticator::auth_challenge` now returns `AuthReply`
  instead of `AuthResult` to carry challenges and final proofs. Exhaustive matches
  must handle five new `ClientError` variants. See the [Rust migration notes](api/rust.md).
- Rust and Python clients can initiate `reauthenticate()` with a 10-second deadline.
  Python `Client` and `AsyncClient` accept a session factory via `set_enhanced_auth`.

#### Localized Diagnostics and Error Causes

- Localize known CLI and Python errors by typed Rust variants, including codec,
  session, transport, TLS, broker, and protocol details.
- Sanitize dynamic diagnostic values and displayed causes: redact URI userinfo and
  authorization, password, token, secret, and API-key values.
- Keep authentication/ACL and enhanced-auth failures generic; preserve exception
  classes, cause order, MQTT data, reason codes, and `no_std` core support.

#### Included Components

- Rust MQTT protocol types, frame codec, session state machine, subscription router,
  TCP/TLS/WebSocket transports, broker engine, and client engine.
- The `mqtt` CLI: broker, publish, subscribe, benchmarking, configuration profiles,
  authentication hashing, and shell completions.
- The `pyrs-mqtt` Python distribution with `Client`, `AsyncClient`, callbacks,
  message events, TLS/mTLS, publish helpers, localization, and type stubs.
- MQTT 3.1 (`MQIsdp/3`), 3.1.1 (`MQTT/4`), and 5.0 (`MQTT/5`) selection.

#### Correctness and Reliability

- Subscription and unsubscription calls wait for matching successful SUBACK and
  UNSUBACK confirmations; Python event pumps continue consuming messages while waiting.
- Connection negotiation enforces CONNACK Maximum QoS, retain/wildcard/shared
  subscription capabilities, and subscription-identifier availability.
- MQTT 5 enhanced authentication runs connection-owned challenge/response exchanges;
  malformed packets, oversized payloads, and invalid acknowledgments are rejected.
- Bounded budgets cover sessions, offline queues, retained messages, Wills, Python
  event queues, and callback workers.
- Optional `redb` persistence recovers sessions, retained messages, offline queues,
  and delayed Will state.

#### Validation and Release Conditions

- Workspace Rust tests, Python wheels, isolated installs, CLI archives, and Cargo
  packages are validated locally; see [release evidence](history/releases.md) for
  dated records and unverified conditions.
- Reference-hardware SLOs and long-duration soaks remain unverified in the delivery
  environment; public package upload permissions are still required.
