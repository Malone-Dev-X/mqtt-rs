---
title: "Authentication & TLS"
description: "Configure username/password authentication, TLS, and mutual TLS for mqtt-rs broker and clients."
tags:
  - docs
status: new
---

## Authentication & TLS

Reject anonymous clients and encrypt/verify production connections using TLS,
including mutual TLS. Build `mqtt` first. Test-only CA/server/client fixtures live
in `crates/mqtt-py/tests/certs/`.

### 1. Username/password file (`--auth-file`)

The file authenticator matches users against a stored **salted, iterated
SHA-256 hash** — never plaintext. Each entry carries hex `salt`, positive
`iterations` and `hash`, plus optional `"groups": ["ops", ...]` for group ACL membership.
Generate entries with `mqtt auth-hash`:

```bash
# Generate one hashed entry and wrap it in the auth-file "users" array:
entry="$(./target/debug/mqtt auth-hash alice 'secret1')"
printf '{"users": [%s]}\n' "$entry" > users.json
# users.json holds no plaintext password; restrict access and exclude it from Git/logs
chmod 600 users.json

./target/debug/mqtt broker --listen mqtt://127.0.0.1:1883 --auth-file ./users.json
```

A legacy entry with a plaintext `password` field is rejected at load time
(`AuthFileLegacyPlaintext`) so the file is regenerated with `auth-hash`. Unknown
top-level or per-user JSON fields are also rejected instead of being ignored.
Usernames must be non-empty, trimmed, and unique (`AuthFileInvalidUser`,
`AuthFileDuplicateUser`); duplicate entries never silently shadow earlier credentials.

**Rejection is fail-secure:**

- Missing/wrong credentials yield v5 CONNACK `NotAuthorized` (0x87) or v3 `BadUserNamePassword` (0x04).
- Supply credentials through `mqtt pub -u mqtt://user:pass@127.0.0.1:1883 ...`
  or Python `pyrs_mqtt.Client(uri, username="alice", password="secret1")`.

!!! note "Authentication boundary"
    `Authenticator` is pluggable; default `AllowAllAuth` is for development.
    Its unimplemented v5 AUTH `auth_challenge` defaults to `Reject`.
    Authentication only verifies credentials; it does not authorize topic access.
    The CLI loads topic grants from `--acl-file`; custom Rust brokers can use `DenyAllAcl`.

#### Initial MQTT 5 enhanced authentication (Rust)

Implement `Authenticator::begin_enhanced_auth(&Connect)` to return a fresh
`Box<dyn EnhancedAuthSession>` for a supported Authentication Method. Its
`step(&[u8]) -> AuthReply` first receives CONNECT Authentication Data, then each
validated client response. `AuthReply` pairs the existing `AuthResult` with `Bytes`:

- `Continue` sends AUTH `ContinueAuthentication` (0x18), the original method and challenge data.
- `Allow` completes with CONNACK `Success`, the original method and optional final server data; zero AUTH rounds are allowed.
- `Reject` sends CONNACK `NotAuthorized` (0x87); its data is discarded.

The factory is called only for MQTT 5 CONNECT with a method. Returning `None`
uses the existing `authenticate` callback, where only `Allow` succeeds. Existing
implementations need no new method. The factory and `step` do not perform network
I/O or restore a delivery Session.

On the Rust client, configure
`ClientConfig::enhanced_auth(EnhancedAuth::new(method, factory))` with
`ProtocolVersion::V5`. Every connection attempt creates an `AuthSession` with
three required callbacks: `initial_data` builds CONNECT data, `respond` answers
each validated challenge, and `finish` verifies final CONNACK data. Missing data
is passed as an empty slice. Implement final verification explicitly; only its
success permits `Connected`, Session recovery and queued publication replay.
`Client::connect` returns the handle before that handshake completes and retries
network/authentication failures with the configured backoff.

Both peers require the original method and `ContinueAuthentication` on every
initial AUTH round, before calling the algorithm. Invalid methods, reason codes
or business packets terminate the exchange; broker protocol rejection uses
CONNACK `ProtocolError` (0x82). A failed CONNACK preserves its reason on the client
without requiring a method echo. The broker applies one `connect_timeout` budget
to authentication/admission; the client applies one 10-second budget to CONNECT
and all AUTH/CONNACK work after transport establishment. Challenges never refresh
these deadlines. Callbacks are synchronous and must return promptly without
blocking I/O; a timeout cannot preempt a blocking callback.

Authentication data is limited to 65535 bytes per value. Broker algorithm replies
exceeding that limit fail with CONNACK `ImplementationSpecificError`; client
callback errors and oversized data produce a generic authentication failure.
The broker also checks complete encoded AUTH and successful CONNACK packets
against CONNECT Maximum Packet Size, including the method, final data and any
assigned client ID. The final packet is checked before takeover or Session
recovery. An oversized packet yields CONNACK `PacketTooLarge` (0x95) if that
minimal rejection fits; otherwise the broker closes without sending a packet.
The new authentication wrappers hide data in Debug output; handshake errors,
logs and client events do not include authentication bytes.

Before CONNACK, client CONNECT and AUTH use the protocol outbound maximum because
the server's receive limit is not yet known. After CONNACK, the independent peer
limit governs every send, including reauthentication. Optional diagnostic properties
may be removed to fit; authentication method and data remain intact. See
[packet-size limits](../explanation/architecture.md#backpressure-and-limits).

EOF, DISCONNECT, timeout or shutdown drops the exchange state. Failed broker
authentication does not take over an existing connection, restore/delete its
Session or activate the new CONNECT Will. Client failure retains its previous
delivery Session for the next attempt, whose algorithm state is newly created.
ACL identity still uses CONNECT username (or `anonymous`) and the final client ID;
the algorithm does not supply a separate principal mapping.

Run the self-contained broker/client example:

```bash
cargo run -p rs-mqtt-broker --example enhanced_auth --locked
```

`crates/mqtt-broker/examples/enhanced_auth.rs` demonstrates two challenges, final
proof verification, reauthentication and QoS 1 message delivery. Its fixed bytes
are for demonstration only. Applications supply the algorithm. The CLI has no
enhanced-auth callbacks or reauthentication command. The [Mosquitto check](../explanation/interop.md)
uses `interop_auth` to verify initial enhanced authentication with an external broker.

#### Reauthentication on an established connection

An accepted MQTT 5 CONNECT containing an Authentication Method permits later
reauthentication. A successful CONNACK echoes that method. The peer starts with
AUTH `Reauthenticate` (0x19) and continues with `ContinueAuthentication` (0x18),
always carrying that original method. The broker validates method and sequence
before calling `auth_challenge`. The hook now returns `AuthReply` (see the
[Rust migration notes](../api/rust.md)). The initial broker session is never reused.

- `Continue` sends AUTH `ContinueAuthentication` with the original method and `data` as the challenge.
- `Allow` sends AUTH `Success` (0x00) with the original method and final `data`.
- `Reject` discards `data`, sends DISCONNECT `NotAuthorized` (0x87) and closes.

Invalid method, direction or order closes the connection with `ProtocolError` (0x82).
If reply data exceeds 65,535 bytes, the broker closes and sends DISCONNECT
`ImplementationSpecificError` (0x83) when it fits. It never truncates authentication
data or sends packets above the negotiated limit.

In Rust call `client.reauthenticate().await?`. In Python configure both client types
with `set_enhanced_auth(method, factory)` before connecting, then call
`client.reauthenticate()` or `await async_client.reauthenticate()`. Each exchange
uses a fresh [session](../api/python.md): `initial_data` starts it, `respond` answers
zero or more challenges and `finish` verifies the final proof. Publishing,
subscriptions and keepalive continue while the exchange is in progress.

The client allows 10 seconds total from the first AUTH Reauthenticate, across all
rounds. Synchronous callbacks cannot be interrupted. Cancelling a wait leaves
submitted packets in effect. A timeout, rejection, protocol error or failed proof
ends the connection; reconnect starts initial authentication with a new session.

#### Public production listener: authentication + ACL + TLS

Use all three controls for a public listener. ACL principals match the authenticated
username exactly; publish entries are MQTT topic filters, while subscribe entries are
MQTT topic filters that cover the requested filter: every topic matched by the
request must also be matched by the grant, with exact equality included. For example,
a grant of `sensors/#` allows subscribing to `sensors/+` or `sensors/room1/#` but not
to `#`; first-level wildcards do not cover `$` topics, and a valid
`$share/<group>/<filter>` request is checked against `<filter>` (exact raw-string
grants remain accepted).

Will topics are authorized during CONNECT and checked again before publication,
including retained writes. ACL identity uses the final, possibly assigned client ID.
An active or stored session belongs to its authenticated principal: another principal
cannot take it over, resume it, or discard it with Clean Start. A reconnect rechecks
stored subscriptions against the current ACL and waits for the previous connection
to finish before restoring state. Older persisted records without an owner are
rejected; use a new client ID or explicitly remove the old session while the broker
is stopped. Development clients without a username share the `anonymous` principal.

```bash
# Both files contain security policy; restrict write/read access and keep them out of Git.
entry="$(./target/debug/mqtt auth-hash alice 'replace-with-a-secret')"
printf '{"users": [%s]}\n' "$entry" > users.json
cat > acl.json << 'EOF'
{"principals": [{"principal": "alice", "publish": ["sensors/alice/#"], "subscribe": ["sensors/alice/+"]}]}
EOF
chmod 600 users.json acl.json

./target/debug/mqtt broker --listen mqtts://0.0.0.0:8883 \
  --tls-cert ./certs/server.crt --tls-key ./certs/server.key \
  --auth-file ./users.json --acl-file ./acl.json --production
```

Connect clients using a hostname covered by the server certificate, the `alice`
credentials, and only the topic operations granted above. `--production` rejects
missing auth/ACL sources, an empty listener set, external plaintext listeners, or
TLS listeners without configured certificate/key paths.

#### Groups, roles, and injected external authenticators

`Identity` carries `principal`, `client_id`, and `groups`. `UserListAuth` fills
`groups` from the auth-file entry after successful authentication; custom
`Authenticator` implementations may override `identity_groups(&Connect, &str) -> Vec<String>`
(default empty) with groups from an external directory/token source. Empty names
are ignored and groups are sorted/deduplicated before any Will, Session, or ACL
decision. Reauthentication validates the identity but does not change captured groups.

ACL JSON adds a `groups` array alongside `principals`; both use the same
`publish`/`subscribe`/`deny_publish`/`deny_subscribe` fields and modes:

```json
{
  "principals": [
    {"principal": "alice", "publish": ["sensors/alice/#"], "subscribe": ["sensors/alice/+"]}
  ],
  "groups": [
    {
      "group": "ops",
      "publish": ["shared/#"],
      "subscribe": ["shared/#"],
      "deny_publish": ["shared/secret/#"],
      "deny_subscribe": ["shared/secret/#"]
    }
  ]
}
```

Principal and all matching group rules are merged. Any matching deny rule wins;
an identity matching neither its principal nor any known group is denied even in
`denylist` mode. Allowlist needs an explicit matching allow rule; denylist allows
unmatched operations for a known principal/group unless denied. Subscription filter
coverage, shared-subscription prefixes, and `$` isolation are evaluated across all
matched rules. Invalid/duplicate/whitespace principal and group names and unknown
fields fail load.

For custom authentication in Rust, `BrokerSharedBuilder::auth` and `.acl` inject
global policy, while `.listener_auth(listener_uri, Arc<dyn Authenticator>)` overrides
that listener's configured/global authenticator. Unknown listener keys fail `build()`.
Injected auth/ACL sources survive `apply_reload`, take precedence over config files,
and count toward the library production-safety guard; listener set changes still fail
reload. The runnable example demonstrates external credential checks, returned groups,
and group-only ACL authorization:

```bash
cargo run -p rs-mqtt-broker --example external_auth --all-features
```

The CLI/Toml file adapter loads `auth_file`, `acl_file`, and TLS certificate/key/CA
dependencies. With `--config` (and also with CLI file options alone), the broker polls
their content every second as well as the TOML file. Valid changes apply atomically to
new connections; invalid/missing content leaves the previous auth/ACL/TLS policy and
TLS acceptors fully active; fixing content retries automatically. Existing connections
keep the policy captured when they connected. Changing listener bindings or any other
startup-only setting (limits, storage, workers, rate limits, `ops_*`, `[otlp]`) rejects
the reload and keeps the previous policy; those settings require a restart.

### 2. Server-authenticated TLS (`mqtts://`)

Configure the server certificate/key for rustls:

```bash
# Server
./target/debug/mqtt broker --listen mqtts://127.0.0.1:8883 \
  --tls-cert ./certs/server.crt --tls-key ./certs/server.key

# CLI client: use mqtts:// with an explicit CA for a private/self-signed server
./target/debug/mqtt sub -u mqtts://127.0.0.1:8883 --ca ./certs/ca.crt 'sensors/#' --count 1
```

`pub`, `sub`, and `bench` accept `--ca <FILE>`, `--cert <FILE>`, `--key <FILE>`, and
`--username <NAME>` (and apply the corresponding profile fields when a profile is
selected). `--ca` replaces the bundled Mozilla public roots for verification; an
explicit CA is required when the server uses a private or self-signed CA. `--cert`
and `--key` must be supplied together. Without an explicit CA, the client still
verifies the server against the bundled Mozilla public roots, so public brokers work
without additional flags. `--tls-cert/--tls-key/--tls-client-ca` remain broker listener
options; the Python/Rust APIs provide the same client TLS material programmatically.

Python with an explicit CA:

```python
c = pyrs_mqtt.Client("mqtts://127.0.0.1:8883", client_id="tls-1")
c.tls_set(ca_pem=open("certs/ca.crt", "rb").read())
c.connect()
```

!!! note "Configure trust explicitly"

    Without an explicit CA, the client trusts the bundled Mozilla public roots,
    so public brokers verify normally; an explicit CA replaces those roots.
    Certificate verification still runs in every case. Nonempty `ca_pem`
    containing zero parseable certificates fails securely rather than silently
    falling back.

### 3. Mutual TLS

`WebPkiClientVerifier` requires a client certificate validated by the configured CA;
anonymous clients are denied.

```bash
# Server: add the client CA
./target/debug/mqtt broker --listen mqtts://127.0.0.1:8883 \
  --tls-cert ./certs/server.crt --tls-key ./certs/server.key \
  --tls-client-ca ./certs/ca.crt
```

=== "CLI"

    ```bash
    ./target/debug/mqtt pub -u mqtts://127.0.0.1:8883 \
      --ca ./certs/ca.crt --cert ./certs/client.crt --key ./certs/client.key \
      sensors/alice/temp 22.5 --qos 1 --wait
    ```

=== "Python"

    ```python
    c = pyrs_mqtt.Client("mqtts://127.0.0.1:8883", client_id="mtls-1")
    c.tls_set(
        ca_pem=open("certs/ca.crt", "rb").read(),
        cert_pem=open("certs/client.crt", "rb").read(),
        key_pem=open("certs/client.key", "rb").read(),
    )
    c.connect()
    ```

=== "Rust"

    ```rust
    use mqtt_client::ClientConfig;
    use mqtt_transport::TransportConfig;

    let config = ClientConfig {
        uri: "mqtts://127.0.0.1:8883".into(),
        client_id: "mtls-1".into(),
        transport_config: TransportConfig {
            ca_pem: Some(std::fs::read("certs/ca.crt")?),
            client_cert_pem: Some(std::fs::read("certs/client.crt")?),
            client_key_pem: Some(std::fs::read("certs/client.key")?),
            ..Default::default()
        },
        ..Default::default()
    };
    ```

Missing/wrong client certificates are rejected during the TLS handshake with no
delivery; a valid certificate supports round trips. Historical evidence is
`crates/mqtt-py/tests/test_tls.py`: 4 cases for one-way TLS, no-CA zero delivery,
mTLS round trip, and missing-client-certificate zero delivery.

### 4. Production checklist

`--production` makes the CLI fail before binding listeners unless `require_auth`
and both auth/ACL file paths are configured, at least one listener exists, and
every listener is either loopback plaintext or TLS with configured certificate
and key paths. A public plaintext listener is unsafe even when a separate TLS
listener exists. Without `--production`, development startup remains available
and keeps its safety warnings. These declarative checks do not validate custom
Rust `Authenticator` or `Acl` implementations; protect files and review custom
policies independently.

### Related

- [Security posture](../explanation/security-posture.md): checked defenses and deployment limits.
- [Conformance](../explanation/conformance.md): TLS/mTLS, CA parsing, and connection tests.
