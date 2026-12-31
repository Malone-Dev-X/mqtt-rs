---
title: "Command-Line Interface"
description: "Use the mqtt CLI for broker, pub, sub, bench, config, auth-hash, completions, and language selection."
tags:
  - docs
status: new
---

## Command-Line Interface

`mqtt` command families and options. Run `mqtt --lang en <command> --help` for
the parser's complete current help. This page is a compact reference, not captured help output.

### Global options

Usage: `mqtt [OPTIONS] <COMMAND>`, with
broker/pub/sub/bench/config/auth-hash/completions.

| Option | Meaning |
| --- | --- |
| `-u, --uri <URI>` | Global connection URI, used when a subcommand has no local URI |
| `-p, --profile <NAME>` | TOML configuration profile |
| `-q, --quiet` | Suppress routine stderr metadata |
| `-v, --verbose...` | Repeat for more logging |
| `--color <COLOR>` | auto (TTY) / always / never; NO_COLOR or TERM=dumb disables color even with always |
| `--lang <LANG>` | auto / en / zh-CN; [language precedence](../api/localization.md) |

Exit codes: `0` success, `1` general error, `2` usage error, `3` connection
failure, `4` protocol error. Localization does not change these values or stream contracts.

See [configuration files](configuration.md) for broker TOML fields and CLI connection profiles.

### Client connection options

`pub`, `sub`, and `bench` accept `--ca <FILE>`, `--cert <FILE>`, `--key <FILE>`, and
`--username <NAME>` in addition to the global `-u`/`-p` options. `--ca` supplies a
custom trust root for `mqtts://`/`wss://`; `--cert` and `--key` enable mutual TLS and
must be supplied together (a missing pair is usage error 2 before connecting).
Unreadable TLS material fails before dialing; stdout stays empty and diagnostics go
to stderr.

Connection profile resolution:

- Explicit `-p NAME` loads that profile (it must exist); `-u URI` overrides only the
  profile URI while its `ca`, `cert`, `key`, and `username` remain defaults.
- Explicit `-u URI` without `-p` skips profile loading, including the configured
  default profile.
- With neither `-u` nor `-p`, the default profile applies when configured; otherwise
  commands use `mqtt://127.0.0.1:1883` with no profile metadata.
- Command-line TLS/username flags override the corresponding profile fields.
  Profile TLS paths are resolved relative to the current working directory.
- Effective URI userinfo credentials take precedence over the profile `username`;
  the profile username is applied as a passwordless explicit username only when the
  URI has no userinfo. An explicit `--username` follows the client rule that explicit
  credentials replace URI credentials as a whole.
- `bench --processes > 1` forwards the resolved URI, TLS paths, and username to its
  worker processes.

### Diagnostic rendering

Known application-owned failures are selected by typed Rust variants and
localized at the CLI boundary. Codec, session, transport, TLS, broker, and
protocol details remain useful in both languages without parsing English
`Display` text. Operating-system and dependency causes remain in the internal
`source()` chain; when shown on stderr, their dynamic text is rendered as a
separate, credential-sanitized detail rather than treated as translated catalog
text. URI userinfo and password/token/secret/API-key values are redacted.

The original source chain is retained for in-process inspection, while
authentication, ACL, enhanced-authentication, payload, and challenge details
remain intentionally generic or private. These presentation rules do not alter
MQTT reason codes, exit codes, stdout business data, or stderr routing.

### `broker`

Repeat `--listen` for several `mqtt://`, `mqtts://`, `ws://`, or `wss://` listeners.

| Option | Meaning |
| --- | --- |
| `--listen <URL>` | Repeatable listen address |
| `--tls-cert / --tls-key` | Server certificate/private key for mqtts/wss |
| `--tls-client-ca <PEM>` | Require client certificates validated by this CA (mTLS) |
| `--auth-file <JSON>` | `{users:[{user,salt,iterations,hash,groups?}]}` salted hashed auth (via `mqtt auth-hash`), enables require_auth |
| `--acl-file <JSON>` | Principal and group (`groups`) publish/subscribe grants; overrides TOML `acl_file` |
| `--production` | Fail before binding unless auth+ACL sources, safe listeners, and safe non-loopback ops configuration are present |
| `--config <TOML>` | `BrokerConfig` file; CLI auth/ACL paths override TOML values |
| `--max-clients <N>` | Concurrent client limit |
| `--max-packet-size <BYTES>` | Maximum complete inbound MQTT packet size in bytes (default 1048576); overrides TOML; 0 is rejected before binding |
| `--topic-alias-max <MAX>` | Local MQTT 5 Topic Alias Maximum (`0`..`65535`); 0 disables inbound aliases; overrides TOML |
| `--workers <N>` | Tokio worker threads; defaults to config `worker_threads`, 0 uses the system default |
| `--metrics` | Install the metrics recorder for `mqtt_*` counters and gauges (periodic log snapshots only; does not start HTTP) |
| `--metrics-interval <SECONDS>` | Metrics snapshot interval in seconds (requires `--metrics`) |
| `--ops-listen <ADDR>` | Optional HTTP(S) operations listen address (`IP:port`) for `/metrics`, `/healthz`, `/readyz`, and `/api/v1/*`; overrides TOML; auto-installs the metrics recorder |
| `--ops-auth-token-file <FILE>` | Bearer token file protecting all operations paths and enabling the management API; overrides TOML |
| `--ops-tls-cert <FILE>` | Operations HTTPS certificate file; requires `--ops-tls-key`; overrides TOML |
| `--ops-tls-key <FILE>` | Operations HTTPS private key file; requires `--ops-tls-cert`; overrides TOML |
| `--publish-rate-limit-per-conn <RATE>` | Per-connection inbound PUBLISH limit in messages/second; 0 or omitted disables |
| `--publish-rate-limit-global <RATE>` | Global inbound PUBLISH limit in messages/second; 0 or omitted disables |

`--production` requires `require_auth`, configured `auth_file` and `acl_file`, at least
one listener, and only loopback plaintext or TLS listeners with certificate/key paths.
Each listener is checked independently; external plaintext is rejected even alongside
TLS. A configured auth file enables `require_auth`; `require_auth=true` without an
auth file is an error. Authentication verifies credentials but does not authorize topics.
Auth files use salted, iterated SHA-256 entries generated by `mqtt auth-hash`; optional
`groups` arrays participate in group ACL rules, and plaintext `password` entries are
rejected at load time. `--production` also requires a non-loopback `ops_listen` to have
both an ops token file and an ops TLS certificate/key pair.

`--ops-listen <ADDR>` (or TOML `ops_listen`) starts an optional HTTP/HTTPS operations
endpoint without requiring `--metrics`; bind or token/TLS failures exit before MQTT
listeners serve. Endpoints are `GET/HEAD /metrics` (Prometheus text
`text/plain; version=0.0.4; charset=utf-8`, including labelled `mqtt_*` series and `$SYS`
counters), `GET/HEAD /healthz` (200 `ok`), `GET/HEAD /readyz` (200 while running, 503
after shutdown), and the authenticated `/api/v1/clients`, `/api/v1/sessions`, and
`/api/v1/retained` management API. With `--ops-auth-token-file`, every path requires
`Authorization: Bearer <token>`; without a token, management routes return `403` while
the read-only baseline stays compatible. `--ops-tls-cert/--ops-tls-key` serve HTTPS.
See [operations](operations.md), [configuration](configuration.md), [`$SYS`](sys-topic.md),
and [architecture](../explanation/architecture.md#observability).

`SIGINT` (`Ctrl-C`) and, on Unix, `SIGTERM` stop the broker gracefully: listeners
stop admitting, active connections drain, background reload/metrics tasks stop, and
OTLP buffers flush within bounded timeouts.

### `pub`

Choose positional `TOPIC [PAYLOAD]`, `--stdin`, or `--file` as the payload source.
`--format raw|json|hex|base64` controls parsing; repeat `--prop k=v` for v5 User
Properties. `--retain`, `--qos 0|1|2`, `--wait`, and
`--connect-timeout` control delivery/connection behavior. `--protocol-version 3.1|3.1.1|5.0`
selects the MQTT version (default 3.1.1). QoS 1 waits for PUBACK only with `--wait`.
QoS 2 always sends PUBREL after a successful PUBREC and waits for PUBCOMP before reporting success.
The default acknowledgment timeout is 30 seconds. Use `--wait --ack-timeout <S>` to set a positive limit.
The deadline includes
submission, network writes, disconnects and automatic reconnects after the initial connection.
At QoS 1 without `--wait`, an in-memory offline enqueue exits with code 3 because the process may exit before replay.
A rejected publication exits with code 4. An acknowledgment timeout exits with code 3 and leaves delivery uncertain.

```text
mqtt pub <TOPIC> [PAYLOAD] [--qos N] [--retain] [--stdin|--file F]
           [--format raw|json|hex|base64] [--prop K=V] [--wait]
           [--ack-timeout S] [--protocol-version 3.1|3.1.1|5.0]
           [--ca F] [--cert F] [--key F] [--username NAME]
```

### `sub`

`sub` restores filters after reconnect within its original timeout. It keeps draining client
events while SUBACK waits are pending, so retained bursts larger than the client event queue
do not stall subscription setup. A closed event stream exits with code 3.
Subscription rejection exits with code 4.

Accepts several filters; options include `--qos`, `--count N` (exit after N
messages), `--timeout S` (exit 0 when elapsed), `--shared <GROUP>`
(`$share/group/...`), `--format raw|json|hex|base64`, and `--client-id`.

```text
mqtt sub [FILTERS]... [--qos N] [--count N] [--timeout S] [--shared GROUP] [--format FMT]
         [--ca F] [--cert F] [--key F] [--username NAME]
```

### `bench`

See [benchmarking](../performance/benchmarks.md). Machine-report labels remain English and stable in either language.

```text
mqtt bench [--connections N] [--subscribers N] [--fanout N] [--rate N] [--duration S]
            [--qos N] [--payload-size N] [--processes N] [--generate] [--e2e]
            [--ca F] [--cert F] [--key F] [--username NAME]
```

Positive `--subscribers` sets the subscriber count; otherwise positive `--fanout`
sets it; otherwise it defaults to `--connections`. Every subscriber receives each
publication, so effective fanout equals the subscriber count and positive
`--subscribers`/`--fanout` values that differ are rejected with exit code 2 before
connecting or spawning workers. `--rate 0` holds connected clients without publishing
(`--subscribers 0 --fanout 0` selects a connection-only hold). `--e2e` measures
receiver-observed QoS 1 end-to-end latency from an embedded payload timestamp and
requires `--qos 1`, `--processes 1`, and `--payload-size` at least 8.
Subscriber setup and reconnect waits drain client events concurrently, discarding
pre-ready retained deliveries from benchmark counts so a large retained burst cannot
block SUBACK handling.

### `config`

Manage SSH-style TOML profiles with `add|list|remove|use`.

```text
mqtt config add <profile> --uri <URI>
mqtt config list | remove <profile> | use <profile>
```

`add` creates/updates a profile; `list` prints configuration; `remove` deletes it;
`use` selects a default. `add` also accepts optional `--ca`, `--cert`, `--key`, and
`--username` fields stored in the profile and applied by `pub`, `sub`, and `bench`
when that profile is selected. Profile/configuration identifiers and TOML
output are language invariant. See [configuration files](configuration.md) for paths, field priority, and TLS behavior.

### `auth-hash`

`mqtt auth-hash <USER> <PASSWORD> [--iterations N]` prints one salted, iterated
SHA-256 credential entry as JSON on stdout, ready to place in an auth file's `users`
array. `--iterations` defaults to `100000` and must be at least 1. The password is used only to derive the
stored hash; avoid putting production secrets in shell history or process logs.
The username must be non-empty without surrounding whitespace, matching auth-file
load validation; invalid usernames exit with code 2 without printing an entry.

### `completions`

`mqtt completions bash|zsh|fish|powershell` writes shell code to stdout without
log contamination. Descriptions follow language selection; tokens/syntax do not change.

### Related

- [Quick Start](../quick-start.md).
- [Authentication and TLS](auth-tls.md).
- [Localization](../api/localization.md).
