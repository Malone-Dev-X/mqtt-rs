---
title: "Configuration Files"
description: "Reference broker TOML fields, defaults, CLI overrides, and CLI connection profiles."
tags:
  - docs
status: new
---

## Configuration Files

`mqtt` reads two independent TOML configuration surfaces:

- A broker configuration file passed explicitly with `mqtt broker --config <FILE>`.
- A per-user client connection-profile file managed by `mqtt config`.

### Broker configuration

Pass `--config broker.toml` to `mqtt broker`. Missing fields use `BrokerConfig::default()`.
CLI options that are present override matching TOML values: `--listen`, `--max-clients`,
`--max-packet-size`, `--topic-alias-max`, `--auth-file`, `--acl-file`, `--tls-cert`,
`--tls-key`, `--tls-client-ca`, `--publish-rate-limit-*`, `--ops-listen`,
`--ops-auth-token-file`, `--ops-tls-cert`, and `--ops-tls-key` replace the corresponding
fields. A non-empty `auth_file` or `--auth-file` enables `require_auth`. `[otlp]` is
configured in TOML. Configuration is validated before listeners bind; unknown fields
(including nested `[otlp]` and `listener_security` tables) are rejected.

Duration fields use a TOML inline table with `secs` and `nanos`, not an integer.

```toml
listeners = ["mqtts://0.0.0.0:8883"]
max_clients = 50000
max_pending_connections = 128
outbound_queue = 1024
max_outbound_entries = 10000
outbound_queue_max_bytes = 67108864
offline_queue_max_entries = 10000
offline_queue_max_bytes = 67108864
will_outbox_max_entries = 10000
will_outbox_max_bytes = 67108864
retained_max_entries = 10000
retained_max_bytes = 67108864
overflow_policy = "disconnect"
connect_timeout = { secs = 10, nanos = 0 }
max_packet_size = 1048576
receive_maximum = 64
topic_alias_max = 0
max_subscriptions = 1024
expiry_sweep_interval = { secs = 30, nanos = 0 }
worker_threads = 0

tls_cert = "./certs/server.crt"
tls_key = "./certs/server.key"
tls_client_ca = "./certs/ca.crt"
auth_file = "./users.json"
acl_file = "./acl.json"
require_auth = true
# ops_listen = "127.0.0.1:9090"  # enables /metrics, /healthz, /readyz, and /api/v1
# ops_auth_token_file = "./ops-token"  # bearer token protects every ops path
# ops_tls_cert = "./certs/ops.crt"  # ops HTTPS certificate/key pair
# ops_tls_key = "./certs/ops.key"
# store_backend = { redb = "data.mqtt.redb" }  # requires the redb-store feature

# [otlp]  # startup-only native OTLP/HTTP protobuf export
# endpoint = "http://127.0.0.1:4318"
# service_name = "mqtt-rs"
# metrics = true
# logs = true
# traces = true
# export_interval = { secs = 10, nanos = 0 }
# timeout = { secs = 10, nanos = 0 }
# headers = { "authorization" = "Bearer <token>" }
# tls_ca = "./certs/otel-ca.pem"
```

| Field | Default | Meaning |
| --- | --- | --- |
| `listeners` | `["mqtt://127.0.0.1:1883"]` | Listener URIs (`mqtt`, `mqtts`, `ws`, `wss`); at least one is required. |
| `max_clients` | `50000` | Concurrent client limit; must be positive. |
| `max_pending_connections` | `128` | Global transport/MQTT handshake concurrency; must be positive. |
| `outbound_queue` | `1024` | Per-connection outbound queue entries; must be positive. |
| `max_outbound_entries` | `10000` | Held QoS exchanges per Session; must be positive. |
| `outbound_queue_max_bytes` | `67108864` | Delivery-queue and Session byte budget; must be in `1..=u32::MAX`. |
| `offline_queue_max_entries` | `10000` | Per-session offline queue entry limit. |
| `offline_queue_max_bytes` | `67108864` | Per-session offline queue byte limit. |
| `will_outbox_max_entries` | `10000` | Global Will notification outbox entries (redb only). |
| `will_outbox_max_bytes` | `67108864` | Global Will notification outbox bytes (redb only). |
| `retained_max_entries` | `10000` | Global retained-topic budget; 0 disables this dimension. |
| `retained_max_bytes` | `67108864` | Global retained data-byte budget; 0 disables this dimension. |
| `overflow_policy` | `"disconnect"` | Slow-consumer policy: `"disconnect"`, `"drop_new"`, or `"drop_old"` (oldest online/stored delivery evicted; a single oversized message is rejected). |
| `connect_timeout` | `{ secs = 10, nanos = 0 }` | Accept-to-admission budget including authentication. |
| `max_packet_size` | `1048576` | Maximum complete inbound MQTT packet size in bytes (default 1 MiB); must be positive. Bounds initial CONNECT/authentication and subsequent packets and is advertised in MQTT 5 CONNACK. |
| `receive_maximum` | `64` | Local MQTT 5 Receive Maximum; must be positive. |
| `topic_alias_max` | `0` | Local MQTT 5 Topic Alias Maximum; 0 disables inbound aliases; overridden by `--topic-alias-max`. |
| `max_subscriptions` | `1024` | Per-session subscription limit; must be positive. |
| `tls_cert`, `tls_key` | omitted | Server certificate and private key for `mqtts`/`wss`; provide both together. |
| `tls_client_ca` | omitted | Client CA PEM for mutual TLS; requires the certificate/key pair. |
| `require_auth` | `false` | Authentication switch; production-safe configurations require it. |
| `auth_file` | omitted | Hashed `--auth-file` credentials JSON; a non-empty path enables authentication. Usernames and optional `groups` must be non-empty, trimmed, and unique. |
| `acl_file` | omitted | Global ACL JSON with `principals` and/or `groups` rules; supports `allowlist` (default) and `denylist` modes with deny precedence. |
| `listener_security` | omitted | Per-listener authentication/TLS override map keyed by listener URI (`require_auth`, `auth_file`, `tls_cert`, `tls_key`, `tls_client_ca`); omitted fields inherit global values and ACL remains global. |
| `expiry_sweep_interval` | `{ secs = 30, nanos = 0 }` | Background session/offline/retained expiry sweep interval; must be positive. |
| `worker_threads` | `0` | Tokio worker threads; 0 uses the system default; `--workers` overrides the runtime count. |
| `store_backend` | `"memory"` | `"memory"` or `{ redb = "path" }`; redb requires the `redb-store` feature. |
| `publish_rate_limit_per_conn` | omitted | Per-connection inbound PUBLISH limit in messages/second; omit or 0 disables. |
| `publish_rate_limit_global` | omitted | Global inbound PUBLISH limit in messages/second; omit or 0 disables. |
| `ops_listen` | omitted | Optional operations listen address (`IP:port`) serving `/metrics`, `/healthz`, `/readyz`, and authenticated `/api/v1/*`; enabling it installs the metrics recorder. |
| `ops_auth_token_file` | omitted | Bearer token file; when set every ops path requires `Authorization: Bearer <token>`, and management API is disabled when no token is configured. |
| `ops_tls_cert`, `ops_tls_key` | omitted | Operations HTTPS certificate and private key paths; provide both together. |
| `otlp` | omitted | Optional native OTLP/HTTP protobuf exporter table (`endpoint`, `service_name`, `metrics`/`logs`/`traces`, `export_interval`, `timeout`, `headers`, `tls_ca`); off by default and startup-only. |
| `allow_insecure_listener` | `false` | Library listener-guard opt-out; the CLI sets it after its own `--production`/warning check. |

Invalid resource limits, a missing TLS certificate/key pair, invalid OTLP fields, unreadable
OTLP CA material, an invalid or missing ops token file, invalid ops TLS material, an
unavailable operations port, or an unsafe `--production` configuration fail before MQTT
listeners start serving. Enabling `ops_listen`/`--ops-listen` or OTLP metrics installs the
`SnapshotRecorder` even without `--metrics`; `--metrics` alone keeps periodic log snapshots
and does not start HTTP. The operations endpoint is disabled by default. Configure a token
to protect every path and enable the management API; `--production` requires token and
HTTPS for a non-loopback operations address. See [operations](operations.md),
[authentication and TLS](auth-tls.md), [CLI](cli.md), and
[security posture](../explanation/security-posture.md) for credential formats, management
routes, and the production guard.

Only authentication, ACL, and TLS policy fields are hot-reloadable: global and listener
`auth_file`/`acl_file`/`tls_*` (as applicable), `require_auth`, and `listener_security`.
Changes are validated atomically and failed changes keep the active policy. Listener
bindings and all other startup-only settings (resource and protocol limits including
`max_packet_size`, `receive_maximum`, and `topic_alias_max`, storage, worker threads,
rate limits, `ops_*`, and `[otlp]`) require a restart; changing them is rejected by reload
and keeps the active policy.

#### Authentication groups and ACL roles

Auth-file user entries accept an optional `"groups": ["ops", "dev"]` array; group names must
be non-empty, trimmed, and unique. Custom `Authenticator` implementations can return groups
through `identity_groups`. ACL files accept both principal and group entries:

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

Principal and all matching group rules are merged. Any matched `deny_*` rule wins; missing
identities, unknown groups, duplicate names, malformed filters, unknown fields, and invalid
modes fail closed. `allowlist` requires an explicit matching allow rule; `denylist` permits
unmatched operations only when the identity matched at least one principal or group entry.
Shared subscriptions and `$` topic isolation follow the same filter-coverage rules as
principal-only ACLs.

### CLI connection profiles

`mqtt config` manages client connection profiles in a per-user TOML file. Path resolution
uses the first available option:

1. `MQTT_CLI_HOME`, used directly as the TOML file path.
2. `%USERPROFILE%/.mqtt/cli.toml`.
3. `.mqtt-cli.toml` in the current directory.

```bash
mqtt config add dev --uri mqtt://127.0.0.1:1883 --username alice --ca ./ca.pem
mqtt config use dev
mqtt config list
mqtt config remove dev
```

`config add` creates or replaces a named profile; `use` sets the top-level `default`;
`list` prints the TOML file; `remove` deletes the profile and clears `default` if it
matched. The generated format is:

```toml
default = "dev"

[profiles.dev]
name = "dev"
uri = "mqtt://127.0.0.1:1883"
username = "alice"
ca = "./ca.pem"
# cert = "./client.crt"
# key = "./client.key"
```

Unknown top-level or per-profile TOML fields are rejected when the profile file is loaded.

| Field | Meaning |
| --- | --- |
| `default` | Default profile name when no explicit URI or `--profile` is given. |
| `profiles.<name>.name` | Profile name stored in the entry. |
| `profiles.<name>.uri` | MQTT connection URI applied to client commands. |
| `profiles.<name>.ca` | CA certificate path applied as the client TLS trust root (relative to the current working directory). |
| `profiles.<name>.cert` | Client certificate path applied for mutual TLS; must be paired with `key`. |
| `profiles.<name>.key` | Client private key path applied for mutual TLS; must be paired with `cert`. |
| `profiles.<name>.username` | Username applied when the effective URI has no userinfo (passwordless explicit username). |

For `pub`, `sub`, and `bench`, connection selection works as follows:

- Explicit `-u/--uri` without `-p/--profile` skips profile loading (including the
  configured default profile); only the explicit URI and command-line TLS/username
  options are used.
- Explicit `-p/--profile NAME` requires that profile to exist. Its `ca`, `cert`, `key`,
  and `username` apply as defaults; `-u/--uri` overrides only the profile URI, and
  command-line TLS/username flags override individual profile fields.
- With neither `-u` nor `-p`, the configured default profile (if any) applies;
  otherwise commands use `mqtt://127.0.0.1:1883` with no profile metadata.
- Profile `ca`/`cert`/`key` paths are resolved relative to the current working
  directory. CLI flags read files before connecting; `--cert` without `--key` (or vice
  versa) is usage error 2.
- URI userinfo credentials take precedence over the profile `username`. The profile
  username applies only when the effective URI has no userinfo; an explicit
  `--username` follows the client rule that explicit credentials replace URI
  credentials as a whole.

`broker`, `config`, `auth-hash`, and `completions` do not resolve profile URIs or fields.

### Related

- [CLI reference](cli.md).
- [Persistence guide](persistence.md): broker `store_backend`.
- [Authentication and TLS](auth-tls.md).
