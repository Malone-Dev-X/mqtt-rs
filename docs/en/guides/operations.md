---
title: "Production Operations"
description: "Run mqtt-rs with per-listener authentication/TLS, reloadable global policy, Prometheus, OpenTelemetry Collector, health checks, and container delivery."
tags:
  - docs
status: new
---

## Production Operations

### Listener authentication, TLS, and hot reload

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

The ACL JSON supports `"mode": "allowlist"` (default) and `"mode": "denylist"`.
Allowlist permits only explicitly matched publish topics and covered subscribe
filters. Denylist rejects matched entries and permits unmatched topics/filters.
Explicit `deny_publish`/`deny_subscribe` rules always win over broader grants.
Missing identities, malformed filters, unknown fields, and invalid policies fail
closed.

When `--config <path>` is set, a running broker checks the file once per second.
Valid changes to global/listener authentication, the global ACL, or listener TLS
material take effect for new connections after complete validation. Invalid TOML,
invalid policy files, missing TLS material, or a changed listener set leave the
previous policy and TLS acceptors active. CLI overrides and production-safety checks
are re-applied on every reload. Existing connections retain the authentication, ACL,
and TLS policy captured for their connection. Listener bind addresses remain fixed
for the process lifetime; restart to change the listening set.

### Prometheus, health, and OpenTelemetry

Enable the operations HTTP endpoint (and optionally periodic metric snapshots):

```bash
mqtt broker --config broker.toml --ops-listen 127.0.0.1:9090 --metrics --metrics-interval 30
```

- `GET /metrics` returns Prometheus text (`mqtt_*` and `$SYS` samples).
- `GET /healthz` is the liveness check; `GET /readyz` is shutdown-aware readiness.
- The operations endpoint is unauthenticated plaintext HTTP; bind it to loopback or a
  trusted network.

The broker does not open OTLP connections itself. `deploy/otel-collector.yml` uses the
OpenTelemetry Collector Contrib Prometheus receiver to scrape `/metrics`, batch the
samples, and print them through the `debug` exporter. Replace the exporter with an
OTLP exporter for a production backend, and keep the Collector next to the broker:

```bash
docker compose -f deploy/docker-compose.yml up --build -d
curl -fsS http://127.0.0.1:9090/healthz
curl -fsS http://127.0.0.1:9090/readyz
curl -fsS http://127.0.0.1:9090/metrics | head
docker compose -f deploy/docker-compose.yml logs otel-collector
```

Structured broker logs still go to stderr through `tracing`; set `RUST_LOG` to choose
log levels. OTel metrics flow through the Collector rather than a built-in trace
exporter.

### Container delivery

The root `Dockerfile` builds `rs-mqtt-cli` in a Rust builder stage and runs as the
non-root `mqtt` user (UID 10001) with a `/healthz` health check:

```bash
docker build -t mqtt-rs:local .
docker run --rm -p 1883:1883 -p 9090:9090 \
  -v "$PWD/deploy:/etc/mqtt-rs:ro" \
  mqtt-rs:local broker --config /etc/mqtt-rs/broker.toml
```

`deploy/docker-compose.yml` starts the broker with `deploy/broker.toml` and an
OpenTelemetry Collector that waits for the broker health check. The default
`deploy/broker.toml` is a loopback/container development profile. For public
listeners, mount credentials, ACL, and TLS files read-only and run with
`--production`; do not bake secrets into the image. The broker image exposes MQTT
`1883` and operations `9090`.

### Executable acceptance checks

```bash
cargo test -p rs-mqtt-cli --test ops --locked
cargo test -p rs-mqtt-broker --all-features ops --locked
uv run --no-project python scripts/operations_smoke.py --mqtt target/debug/mqtt.exe
uv run --no-project python -m unittest scripts.tests.test_operations_docs
```

`operations_smoke.py` validates the Compose and Collector configs, checks
`/healthz`, `/readyz`, live `/metrics`, publishes a real MQTT message, and verifies
that the Collector receives `mqtt_*` metrics. Use `--skip-collector` when Docker is
not available; that skips only the live Collector container check.
