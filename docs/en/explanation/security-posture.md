---
title: "Security Posture"
description: "Historical comparisons with similar products, checked parsing boundaries, operational defaults, and supply-chain defenses."
tags:
  - docs
status: new
---

## Security Posture

> This page retains the November 2026 comparison of similar-product issues and
> explains checked defenses/configuration boundaries. GHSA identifiers are the
> historical abbreviated identifiers, not a complete advisory index. See ADR-0015.

### Overview

The protocol core uses Rust ownership, forbids local unsafe code, checks `Bytes`
boundaries, returns explicit errors, and bounds queues. These measures and tests
establish defenses only for the inspected paths; they do not guarantee freedom
from vulnerabilities/leaks or cover dependency implementations. The broker defaults
to no authentication. Configure production authentication, authorization, and TLS explicitly.

### Product comparisons

#### mosquitto (7 advisories)

| Historical issue | ID | Severity | This engine's position |
| --- | --- | --- | --- |
| Uninitialized heap read from truncated Will payload length | GHSA-6hx2 | Medium | **Checked path:** `take(len)` bounds checks return `Truncated` for insufficient payload |
| Unchecked return allows arbitrary passwords | GHSA-878w | High | **Implementation boundary:** `AuthResult` drives acceptance, continuation, or rejection |
| Unauthenticated WS listener RCE | GHSA-6j8m | Critical | **No corresponding command surface:** `Listener::Ws/Wss` validates MQTT subprotocol; no executable scripts/commands; auth follows broker config |
| PROXY v2 TLV bypasses TLS/cert checks | GHSA-m6rg | Low | **Not applicable:** no PROXY protocol in v1; rustls performs standard validation; no TLV input surface |
| Will Delay ineffective | GHSA-5vjv | Low | **Implemented:** `WillDelayInterval`; historical location `actor.rs:368/929`, v5; `will_delay_v3_always_zero` |
| Malicious mosquitto_ctrl $CONTROL crashes (×2) | GHSA-cp35/c9wr | Medium | **Not applicable:** no private $CONTROL extension; codec tests/fuzz cover packet validation separately |

#### EMQX (2 advisories)

| Historical issue | ID | Severity | This engine's position |
| --- | --- | --- | --- |
| eMudhra root CA supply chain | GHSA-qxwr | Medium | No eMudhra dependency; operators/clients select rustls CAs |
| Plugin privilege escalation through admin key to RCE | GHSA-cp9x | Medium | No plugin system or admin API; outside this single-node engine's scope |

#### NanoMQ (22 advisories; first 10 from page 1)

| Historical issue | ID | Severity | This engine's position |
| --- | --- | --- | --- |
| Heap OOB in `nmq_subinfo_decode` SUBSCRIBE | GHSA-pf97 | High | **Checked:** insufficient `Bytes` length returns `Truncated` |
| Heap underflow from short base64 token in `basic_authorize` | GHSA-cgxg | High | `Authenticator` owns authentication; core does not parse these base64 tokens |
| Malformed SUBSCRIBE accepted, ASAN OOB read | GHSA-w4xh | Medium | Illegal fields return `Malformed`; tests/fuzz cover some malformed inputs |
| Memory leak in 0.24.11 | GHSA-wxff | Medium | Rust values own messages/sessions; long-term RSS/leaks still require soak verification |
| Null dereference during session restore | GHSA-q36f | Medium | `StoredSession` values replace that C structure restore path |
| QUIC dialer type confusion | GHSA-9fgw | Medium | QUIC not implemented; extension point only |
| REST `properties_parse` null dereference | GHSA-qq2v | Medium | No REST API; outside scope |
| v5 CONNECT decode null dereference | GHSA-52qr | Low | Rust values and error returns on this decode path |
| **O(N²) v5 property parsing DoS** | GHSA-6mwg | Low | **Algorithm/regression checked:** evidence 1 below |
| **Infinite UNSUBSCRIBE decode loop DoS** | GHSA-m7mp | Low | **Loop bound checked:** evidence 2 below |

#### Client security boundaries

Check trust, reconnection, callbacks, and offline buffering separately; broker
tests alone cannot establish client security.

| Concern | Boundary |
| --- | --- |
| TLS trust | rustls verifies server certificates; with no explicit CA the client uses the bundled Mozilla public roots (`webpki-roots`), and an explicit CA replaces that store; validation is never skipped |
| Reconnect resources | Exponential backoff, jitter, configurable cap |
| Blocking callbacks/exceptions | `Python::detach` releases the GIL for blocking waits; bridge handles callback exceptions |
| Offline QoS 1/2 bounds | Bounded VecDeque, entry/byte caps (10000 / 64MiB defaults), overflow policy |
| Cross-task session access | Driver owns `Session`; channels carry commands/events; Python callback slots are synchronized |

### Checked parsing boundaries

1. **O(N²) v5 properties (GHSA-6mwg):** `Properties` uses a `Vec` (historical
   `properties.rs:216`). `insert` (:231) scans with `.any()` only for non-repeatable
   IDs (`!id.allows_multiple()`). `UserProperty` and `SubscriptionIdentifier`
   skip the scan and `push` in O(1), making N user properties O(N); the number of
   non-repeatable types is bounded (~25). NanoMQ's historical C implementation
   performed a linear find on every insert, including user properties.
   Tests: `insert_multiple_is_linear_not_quadratic` (proto),
   `decode_connect_1000_user_properties_ok`, `decode_properties_linear_not_quadratic` (codec).
2. **Infinite decode loop (GHSA-m7mp):** historical `decode_properties`
   (`decode.rs:261`) loops while `!p.is_empty()`. Each iteration advances one ID
   byte plus its `take_*` value. `p` is bounded by `take(len)` (:259), so progress
   is finite. `take_varint` (:358) is bounded to four bytes.

### Operational defaults and production tightening

- `BrokerConfig.require_auth=false` defaults to allow-all for development.
- The default listener set is loopback (`mqtt://127.0.0.1:1883`), so a bare library
  configuration no longer exposes a public plaintext port out of the box.
- `mqtt://` and `ws://` are plaintext; `mqtts://` and `wss://` use TLS. Without a custom CA
  the client verifies against the bundled Mozilla roots; a custom CA replaces that store.
  Certificate validation is never disabled.
- `BrokerConfig::is_production_safe()` requires `require_auth`, configured auth and
  ACL files, a nonempty listener set, and each listener to be loopback plaintext or
  TLS with certificate/key paths. It evaluates listeners independently, so TLS does
  not make a separate public plaintext listener safe. The CLI warns on stderr unless
  `--production` is requested, in which case an unsafe configuration is rejected
  before listener binding.
- The library entry points `accept_loop` / `accept_loop_tls` apply the same guard: a
  configuration that is not production-safe is refused with `BrokerError::UnsafeListener`
  unless `BrokerConfig.allow_insecure_listener` is set. That opt-out is for local
  development and tests; the CLI sets it for its own (already-warned) development path.
- The optional operations endpoint (`ops_listen` / `--ops-listen`) is disabled by default.
  Configure `ops_auth_token_file` to require constant-time Bearer authentication on every
  path and to enable the `/api/v1` management API; without a token management routes return
  `403 management_disabled`. `ops_tls_cert`/`ops_tls_key` enable HTTPS. Non-loopback ops
  addresses require both token and TLS under `--production`. Token/Authorization values and
  OTLP header values are never logged; management responses omit retained payloads and
  internal storage errors.
- Native OTLP export (`[otlp]`) is opt-in and startup-only. HTTPS verifies certificates with
  bundled roots or the configured `tls_ca` (no skip-verify option); headers are redacted from
  Debug/diagnostics; captured logs/spans filter credential-like fields and bound queues, and
  export failures never block broker traffic or health checks.
- Auth files may carry optional `groups`; ACL files merge principal and group rules with deny
  precedence. Missing identities, unknown groups, invalid/duplicate names/filters, and unknown
  fields fail closed. Custom `Authenticator::identity_groups` supplies groups for external
  backends; `BrokerSharedBuilder::auth`/`.acl`/`.listener_auth` injections take precedence over
  file config, persist across reload, and count as auth/ACL sources for the library guard
  (custom trait implementations remain trusted application code).
- The CLI and broker reload TOML plus all referenced auth/ACL/TLS dependency file contents
  atomically: complete validation precedes policy/TLS-acceptor swap; any invalid/missing file
  keeps the last usable policy intact and recovery retries on later content changes. Existing
  connections retain their captured auth/ACL/TLS policy.

For the CLI, use `--auth-file`, `--acl-file`, and TLS for public listeners, then
enable `--production`. Loopback may remain plaintext. The file-based CLI guard checks
declared files and listener/ops settings; library builders can additionally inject
explicit Rust auth/ACL sources.

- `--auth-file <json>` stores salted, iterated SHA-256 credentials
  (`{"users":[{"user","salt","iterations","hash","groups"?}]}`, generated by `mqtt auth-hash`);
  legacy plaintext `password` entries and empty, whitespace-padded, duplicate, or invalid
  usernames and group names are rejected
  (`AuthFileLegacyPlaintext`, `AuthFileInvalidUser`, `AuthFileDuplicateUser`, `AuthFileInvalidGroup`).
  Loading sets `require_auth=true` and installs `UserListAuth` in `BrokerShared.auth`.
  Missing/wrong credentials return v5 `NotAuthorized` / v3 `BadUserNamePassword`.
  Protect auth files (`chmod 600`, exclude from Git/logs); avoid putting production
  secrets in shell history because `auth-hash` accepts the password as an argument.
- `--acl-file <json>` uses `principals` and/or `groups` entries. For example,
  `{"principals":[{"principal":"alice","publish":["sensors/#"],"subscribe":["sensors/+"]}]}`
  grants a principal, while
  `{"groups":[{"group":"ops","publish":["shared/#"],"deny_publish":["shared/secret/#"]}]}`
  grants a group with an explicit deny.
  Principal names match the authenticated username exactly and all matching identity groups
  merge; any matching deny rule wins and identities without a principal/group entry are denied.
  Publish uses MQTT filter
  matching and subscribe grants are MQTT filters that cover the requested filter
  (every topic matched by the request must be matched by the grant; exact equality
  remains allowed). For example, `sensors/#` permits subscribing to `sensors/+` or
  `sensors/room1/#` but not to `#`; first-level wildcards do not cover `$` topics, and
  valid `$share/<group>/<filter>` requests are checked against `<filter>`. Missing or
  uncovered grants are denied.
  Authentication alone does not authorize topics; protect ACL files from unauthorized edits.
- `--tls-client-ca <pem>` requires a client certificate validated by the CA;
  `WebPkiClientVerifier` denies anonymous clients. Missing/wrong certs fail the handshake.
- Evidence: `auth_file_accepts_valid_credentials`,
  `auth_file_rejects_unauthenticated_connect`, `injected_listener_auth_resolves_groups_and_enforces_group_acl`,
  `reload_changes_new_connections_while_existing_connection_keeps_captured_policy` in broker tests;
  `crates/mqtt-broker/src/acl_file/tests.rs`, `crates/mqtt-broker/src/auth_file/tests.rs`,
  `crates/mqtt-broker/tests/ops_http.rs`, `crates/mqtt-cli/tests/{ops,reload,observability}.rs`,
  and `crates/mqtt-py/tests/test_tls.py` (4 cases, including missing-client-cert zero delivery).

### Supply chain and release signing

- Release artifacts are covered by `SHA256SUMS` (every artifact + `release-manifest.json`, not
  itself) checked by `package_release.py verify`.
- `package_release.py sign` adds an ed25519 signature beside `SHA256SUMS` and
  `release-manifest.json` (`<file>.sig`, embedding the signing public key). The signed checksum
  file transitively covers every artifact.
- Trust anchor: `scripts/release-trust-set.json` lists the trusted public keys (with labels);
  verification accepts any trusted key, so multiple maintainers and key rotation are supported —
  add a new key before retiring an old one. The private key is out-of-band (maintainers; CI
  secret `RELEASE_SIGNING_KEY`), never committed (`release-signing*.key` is gitignored).
- `verify` is fail-secure: with a trust set configured it enforces both signatures and fails on
  a missing or invalid one; with no trust set present it warns and skips so a keyless local build
  still runs. CI `release-assemble` signs the assembled directory and verifies it.
- Evidence: `scripts/tests/test_release_sign.py` (round-trip, multi-key trust set, untrusted
  key, tampered file, missing signature, trust-set loading, fail-secure enforcement).
