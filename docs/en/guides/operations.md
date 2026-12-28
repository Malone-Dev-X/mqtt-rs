---
title: "Production Operations"
description: "Run mqtt-rs with per-listener authentication/TLS, dependency-file hot reload, authenticated HTTPS operations and management API, native OTLP/HTTP export, Prometheus, health checks, and executable operations checks."
tags:
  - docs
status: new
---

## Production Operations

### Listener authentication, TLS, and dependency hot reload

Authentication, ACL, and TLS material are configured globally. Each listener URI can
override only authentication and TLS fields; ACL policy is always global:

```toml
listeners = ["mqtt://127.0.0.1:1883", "mqtts://0.0.0.0:8883"]

require_auth = true
auth_file = "/etc/mqtt-rs/users.json"
acl_file = "/etc/mqtt-rs/acl.json"
tls_cert = "/etc/mqtt-rs/server.crt"
tls_key = "/etc/mqtt-rs/server.key"
tls_client_ca = "/etc/mqtt-rs/client-ca.crt"

[listener_security."mqtts://0.0.0.0:8883"]
require_auth = true
auth_file = "/etc/mqtt-rs/edge-users.json"
tls_cert = "/etc/mqtt-rs/edge.crt"
tls_key = "/etc/mqtt-rs/edge.key"
tls_client_ca = "/etc/mqtt-rs/edge-client-ca.crt"
```

Omitted listener fields inherit the corresponding global field. `require_auth = false`
on a listener is a development-only opt-out; production safety still requires
authentication and a global ACL, and every listener must be loopback plaintext or
have certificate/key material. A listener `auth_file` loads credentials for that
listener only. There is no listener-local `acl_file`.

The ACL JSON supports `"mode": "allowlist"` (default) and `"mode": "denylist"`,
principal entries, and user-group entries (`"groups"`). Principal and all matching
group rules are merged; explicit `deny_publish`/`deny_subscribe` rules always win.
Missing identities, unknown groups, malformed filters, duplicate names, unknown
fields, and invalid policies fail closed. Authentication files may attach
`"groups"` to `users` entries, and custom `Authenticator` implementations can return
groups through `identity_groups`. See [authentication and TLS](auth-tls.md).

When `--config <path>` is set, or when CLI file options configure authentication, ACL,
or TLS without a config file, a running broker checks the effective files once per
second. It watches the TOML file (when present) and the content of every referenced
`auth_file`, `acl_file`, `tls_cert`, `tls_key`, and `tls_client_ca`, including
`listener_security` overrides. Valid changes to authentication, ACL, or TLS material
take effect for new connections only after complete validation. Invalid TOML, invalid
or missing policy files, invalid TLS material, or a changed listener set leave the
previous policy and TLS acceptors fully active; fixing the content triggers another
attempt. CLI overrides and production-safety checks are re-applied on every reload.
Existing connections retain the authentication, ACL, and TLS policy captured for their
connection. Listener bind addresses remain fixed for the process lifetime; restart to
change the listening set. All other startup-only settings (resource and protocol limits,
storage, workers, rate limits, `ops_*`, and `[otlp]`) also require a restart; changing
them rejects the reload and leaves the active policy in place. Run public deployments with
`--production` so unsafe authentication, ACL, plaintext listener, or exposed operations
combinations are rejected at startup.

### Operations endpoint, authentication, TLS, and management API

Enable the operations HTTP endpoint with an optional bearer token file and HTTPS
certificate pair:

```toml
ops_listen = "0.0.0.0:9090"
ops_auth_token_file = "/etc/mqtt-rs/ops-token"
ops_tls_cert = "/etc/mqtt-rs/ops.crt"
ops_tls_key = "/etc/mqtt-rs/ops.key"
```

Equivalent CLI overrides are `--ops-listen`, `--ops-auth-token-file`, `--ops-tls-cert`,
and `--ops-tls-key`. The token file is UTF-8; surrounding ASCII whitespace is trimmed
and empty, internal-whitespace, control-character, missing, or invalid UTF-8 content is
rejected before MQTT listeners start. Token values and `Authorization` headers are
never logged.

- When a token is configured, every path (`/metrics`, `/healthz`, `/readyz`, and
  `/api/v1/*`) requires `Authorization: Bearer <token>`. Missing, malformed, duplicate,
  or incorrect credentials return `401` with `WWW-Authenticate: Bearer` and a JSON error.
  Comparison is constant-time.
- Without a token, `/metrics`, `/healthz`, and `/readyz` keep their baseline plaintext or
  HTTPS behavior; `/api/v1/*` returns `403` with `management_disabled`.
- With `ops_tls_cert`/`ops_tls_key`, the listener serves HTTPS (rustls) with bounded TLS
  handshakes and the existing request bounds (8 KiB headers, 5-second connection
  deadline, 64 concurrent connections).
- `GET/HEAD /metrics` returns Prometheus text (`mqtt_*` and `$SYS` samples).
  `GET/HEAD /healthz` is liveness; `GET/HEAD /readyz` is shutdown-aware readiness.
- `--production` requires a non-loopback operations address to configure both a token
  file and a TLS certificate/key pair. Loopback may remain tokenless/plaintext for
  local development, with management disabled when no token is configured.

Authenticated management endpoints return `application/json; charset=utf-8` and use a
stable JSON error body `{"error":"<code>","message":"<detail>"}`. Collection endpoints
accept only `limit` (default 100, range 1..=1000) and `offset` (default 0); unknown,
duplicate, or invalid parameters return `400`. Responses use
`{"items":[...],"total":N,"limit":L,"offset":O}` with deterministic ordering.

| Route | Contract |
| --- | --- |
| `GET/HEAD /api/v1/clients` | Active connections sorted by `client_id`; items include `client_id`, `principal`, `persistent`, `protocol_version`. |
| `DELETE /api/v1/clients/{client_id}` | Requests disconnect (`204`); MQTT 5 receives `DISCONNECT` `0x98 AdministrativeAction`, MQTT 3 closes; missing `404`. Persistent sessions remain stored. |
| `GET/HEAD /api/v1/sessions` | Stored sessions sorted by `client_id`; items include `principal`, `clean_start`, subscription filters, `online`, and `expires_in_seconds`. |
| `DELETE /api/v1/sessions/{client_id}` | Deletes an offline session, offline queue, exchanges, and routes (`204`); `409 session_online` while connected; missing `404`. |
| `GET/HEAD /api/v1/retained` | Retained metadata sorted by topic: `topic`, `qos`, `payload_bytes`, `expires_in_seconds`; payloads are never returned. |
| `DELETE /api/v1/retained?topic=<encoded>` | Removes one exact retained topic and frees quota (`204`); missing/invalid parameters `400`, absent topic `404`. |

Unsupported methods return `405` with the route's `Allow` header; unknown routes return
`404`; storage failures return `500 internal_error` without internal details.

### Prometheus, health, and native OTLP export

Existing Prometheus and health endpoints remain available with or without native OTLP.
Configure `[otlp]` to make the broker export OTLP/HTTP protobuf directly:

```toml
[otlp]
endpoint = "http://127.0.0.1:4318"
service_name = "mqtt-rs"
metrics = true
logs = true
traces = true
export_interval = { secs = 10, nanos = 0 }
timeout = { secs = 10, nanos = 0 }
# headers = { "authorization" = "Bearer <token>" }
# tls_ca = "/etc/mqtt-rs/otel-ca.pem"
```

The broker POSTs `application/x-protobuf` requests to `/v1/metrics`, `/v1/logs`, and
`/v1/traces` under `endpoint` (appending after any base path). Metrics include recorded
`mqtt_*` and `$SYS` samples with labels preserved; logs carry structured tracing events
(including reload outcomes); traces carry connection and operations request spans. Header
values and embedded endpoint credentials are redacted from `Debug` and diagnostics. HTTPS
uses bundled public roots or the configured `tls_ca`
without any insecure skip-verify option. Invalid endpoints, disabled signal sets,
invalid intervals/timeouts/headers, or unreadable/invalid CA material fail startup
before listeners bind. Export failures are logged without credentials, never block MQTT
or health checks, use bounded queues, and are retried on the next interval. `[otlp]`
changes require a restart. Enabling OTLP metrics installs the metrics recorder even
without `--metrics` or `--ops-listen`. Enabling/using `/metrics` and health endpoints is
unchanged; `[otlp]` is off by default and opens no OTLP connections when absent.

`deploy/otel-collector.yml` is a standalone OpenTelemetry Collector Contrib config with both a
Prometheus receiver scraping `http://127.0.0.1:9090/metrics` and an OTLP/HTTP receiver
on `127.0.0.1:4318`, with metrics, logs, and traces pipelines feeding the `debug`
exporter. Replace the exporter for a production backend:

```bash
otelcol-contrib --config deploy/otel-collector.yml
curl -fsS -H "Authorization: Bearer $(cat /etc/mqtt-rs/ops-token)" https://127.0.0.1:9090/healthz
curl -fsS -H "Authorization: Bearer $(cat /etc/mqtt-rs/ops-token)" https://127.0.0.1:9090/metrics | head
```

### Executable acceptance checks

```bash
cargo test -p rs-mqtt-cli --test ops --test reload --test observability --locked
cargo test -p rs-mqtt-broker --all-features ops --locked
cargo test -p rs-mqtt-broker --example external_auth --all-features
uv run --no-project python scripts/operations_smoke.py --mqtt target/debug/mqtt.exe
uv run --no-project python -m unittest scripts.tests.test_operations_docs
```

`operations_smoke.py` starts a real broker with authenticated HTTPS operations and a
fake OTLP receiver, checks `/healthz`, `/readyz`, live `/metrics`, authenticated
management list/delete calls after a real publish, and native OTLP requests. The
Collector configuration is provided as a standalone `otelcol-contrib` config; adapt its
receivers, targets, and exporter for the deployment environment.
