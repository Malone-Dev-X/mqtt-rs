---
title: "生产运维"
lang: zh-CN
description: "使用逐监听器认证/TLS、可重载全局策略、Prometheus、OpenTelemetry Collector、健康检查与容器交付运行 mqtt-rs。"
tags:
  - docs
status: new
---

## 生产运维

### Listener 认证、TLS 与热重载

认证、ACL 与 TLS 材料是全局配置；每个监听器 URI 只能覆盖认证与 TLS 字段，
ACL 策略始终全局：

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

监听器未设置的字段继承对应全局字段。监听器上的 `require_auth = false` 是仅限开发
的显式关闭；生产安全仍要求认证与全局 ACL，且每个监听器必须是回环明文或具备证书/私钥
材料。监听器 `auth_file` 只加载该监听器的凭据；不存在监听器级 `acl_file`。

ACL JSON 支持 `"mode": "allowlist"`（默认）与 `"mode": "denylist"`。allowlist
只允许明确匹配的发布主题与覆盖的订阅过滤器；denylist 拒绝命中条目并允许未命中
主题/过滤器。显式 `deny_publish`/`deny_subscribe` 始终优先于更宽泛的授权。
缺少身份、畸形过滤器、未知字段与无效策略均按拒绝处理。

设置 `--config <path>` 后，运行中的 broker 每秒检查一次该文件。全局/监听器认证、
全局 ACL 或监听器 TLS 材料的有效变更在完整校验后对新连接生效。无效 TOML、无效策略
文件、缺失 TLS 材料或监听集合变化会保留上一个有效策略与 TLS acceptor。CLI 覆盖项与
生产安全校验在每次重载时重新应用。已有连接保留其连接建立时捕获的认证、ACL 与 TLS
策略。监听地址在进程生命周期内固定，变更监听集合需要重启。

### Prometheus、健康检查与 OpenTelemetry

启用运维 HTTP 端点（可按需启用周期指标快照）：

```bash
mqtt broker --config broker.toml --ops-listen 127.0.0.1:9090 --metrics --metrics-interval 30
```

- `GET /metrics` 返回 Prometheus 文本格式（`mqtt_*` 与 `$SYS` 样本）。
- `GET /healthz` 为存活检查；`GET /readyz` 为关闭感知的就绪检查。
- 运维端点是明文、无鉴权 HTTP；应绑定回环或受信网络。

broker 自身不建立 OTLP 连接。`deploy/otel-collector.yml` 使用
OpenTelemetry Collector Contrib 的 Prometheus receiver 抓取 `/metrics`，经 batch
处理后通过 `debug` exporter 输出。生产环境把 exporter 替换为 OTLP exporter，并让
Collector 与 broker 同机部署：

```bash
docker compose -f deploy/docker-compose.yml up --build -d
curl -fsS http://127.0.0.1:9090/healthz
curl -fsS http://127.0.0.1:9090/readyz
curl -fsS http://127.0.0.1:9090/metrics | head
docker compose -f deploy/docker-compose.yml logs otel-collector
```

broker 的结构化日志仍由 `tracing` 写到 stderr，可用 `RUST_LOG` 选择日志级别；
OTel 指标通过 Collector 流转，而不是内置 trace exporter。

### 容器交付

根目录 `Dockerfile` 在 Rust builder 阶段构建 `rs-mqtt-cli`，运行阶段使用非 root
`mqtt` 用户（UID 10001），并带 `/healthz` 健康检查：

```bash
docker build -t mqtt-rs:local .
docker run --rm -p 1883:1883 -p 9090:9090 \
  -v "$PWD/deploy:/etc/mqtt-rs:ro" \
  mqtt-rs:local broker --config /etc/mqtt-rs/broker.toml
```

`deploy/docker-compose.yml` 用 `deploy/broker.toml` 启动 broker，并启动等待 broker
健康检查的 OpenTelemetry Collector。默认 `deploy/broker.toml` 是容器开发配置；
对外监听须只读挂载凭据、ACL、TLS 文件并使用 `--production`，不要把密钥烘焙进镜像。
镜像暴露 MQTT `1883` 与运维 `9090`。

### 可执行验收检查

```bash
cargo test -p rs-mqtt-cli --test ops --locked
cargo test -p rs-mqtt-broker --all-features ops --locked
uv run --no-project python scripts/operations_smoke.py --mqtt target/debug/mqtt.exe
uv run --no-project python -m unittest scripts.tests.test_operations_docs
```

`operations_smoke.py` 校验 Compose 与 Collector 配置，检查 `/healthz`、`/readyz`、
实时 `/metrics`，发布真实 MQTT 消息，并验证 Collector 收到 `mqtt_*` 指标。没有 Docker
时可用 `--skip-collector`，该选项只跳过 Collector 容器实跑。
