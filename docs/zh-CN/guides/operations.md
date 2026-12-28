---
title: "生产运维"
lang: zh-CN
description: "使用逐监听器认证/TLS、依赖文件热重载、带鉴权 HTTPS 运维与管理 API、原生 OTLP/HTTP 导出、Prometheus、健康检查与可执行运维检查运行 mqtt-rs。"
tags:
  - docs
status: new
---

## 生产运维

### Listener 认证、TLS 与依赖文件热重载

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

ACL JSON 支持 `"mode": "allowlist"`（默认）、`"mode": "denylist"`、主体条目与用户组
条目（`"groups"`）。主体与所有匹配组的规则合并；显式 `deny_publish`/`deny_subscribe`
始终优先。缺少身份、未知组、畸形过滤器、重复名称、未知字段与无效策略均按拒绝处理。
认证文件可在 `users` 条目附加 `"groups"`，自定义 `Authenticator` 也可通过
`identity_groups` 返回组。详见[认证与 TLS](auth-tls.md)。

设置 `--config <path>`，或仅用 CLI 文件参数配置认证、ACL、TLS 而未提供配置文件时，
运行中的 broker 每秒检查生效文件。它监听 TOML 文件（如存在）以及每个引用的
`auth_file`、`acl_file`、`tls_cert`、`tls_key`、`tls_client_ca` 的内容，包括
`listener_security` 覆盖项。认证、ACL 或 TLS 材料的有效内容变更只有在完整校验后才对
新连接生效。无效 TOML、缺失或无效策略文件、无效 TLS 材料或监听集合变化会完整保留上
一个有效策略与 TLS acceptor；修复内容后会再次尝试重载。CLI 覆盖项与生产安全校验在每次
重载时重新应用。已有连接保留其连接建立时捕获的认证、ACL 与 TLS 策略。监听地址在进程
生命周期内固定，变更监听集合需要重启。其他启动期配置（资源／协议上限、存储、工作线程、
限速、`ops_*` 与 `[otlp]`）同样需要重启；修改这些字段会拒绝重载并保留当前生效策略。
对外部署使用 `--production`，使不安全的认证、ACL、明文监听或暴露的运维组合在启动时
被拒绝。

### 运维端点、鉴权、TLS 与管理 API

启用运维 HTTP 端点并可选配置 Bearer 令牌文件与 HTTPS 证书对：

```toml
ops_listen = "0.0.0.0:9090"
ops_auth_token_file = "/etc/mqtt-rs/ops-token"
ops_tls_cert = "/etc/mqtt-rs/ops.crt"
ops_tls_key = "/etc/mqtt-rs/ops.key"
```

对应 CLI 覆盖项为 `--ops-listen`、`--ops-auth-token-file`、`--ops-tls-cert`、`--ops-tls-key`。
令牌文件为 UTF-8；去除首尾 ASCII 空白后，若为空、含内部空白、控制字符、缺失或非法
UTF-8，都会在 MQTT 监听器启动前被拒绝。令牌值与 `Authorization` 头不会写入日志。

- 配置令牌后，所有路径（`/metrics`、`/healthz`、`/readyz` 与 `/api/v1/*`）都要求
  `Authorization: Bearer <token>`。缺失、格式错误、重复或错误凭据返回 `401`，携带
  `WWW-Authenticate: Bearer` 与 JSON 错误；比较采用常量时间。
- 未配置令牌时，`/metrics`、`/healthz`、`/readyz` 保持既有明文或 HTTPS 行为；
  `/api/v1/*` 返回 `403`（`management_disabled`）。
- 配置 `ops_tls_cert`/`ops_tls_key` 后提供 HTTPS（rustls），保留有界 TLS 握手及现有
  请求上限（8 KiB 请求头、5 秒连接期限、64 并发连接）。
- `GET/HEAD /metrics` 返回 Prometheus 文本（`mqtt_*` 与 `$SYS` 样本）；
  `GET/HEAD /healthz` 是存活检查；`GET/HEAD /readyz` 是关闭感知就绪检查。
- `--production` 要求非回环运维地址同时配置令牌文件与 HTTPS 证书/私钥对。回环地址
  仍可无令牌、明文用于本地开发，此时管理 API 关闭。

带认证的管理端点返回 `application/json; charset=utf-8`，错误体固定为
`{"error":"<code>","message":"<detail>"}`。集合端点只接受 `limit`（默认 100，范围
1..=1000）与 `offset`（默认 0）；未知、重复或非法参数返回 `400`。响应使用
`{"items":[...],"total":N,"limit":L,"offset":O}` 并保持稳定排序。

| 路由 | 契约 |
| --- | --- |
| `GET/HEAD /api/v1/clients` | 按 `client_id` 排序的在线连接；条目含 `client_id`、`principal`、`persistent`、`protocol_version`。 |
| `DELETE /api/v1/clients/{client_id}` | 请求断开（`204`）；MQTT 5 收到 `DISCONNECT` `0x98 AdministrativeAction`，MQTT 3 直接关闭；不存在返回 `404`。持久会话保留在存储中。 |
| `GET/HEAD /api/v1/sessions` | 按 `client_id` 排序的持久会话；条目含 `principal`、`clean_start`、订阅过滤器、`online` 与 `expires_in_seconds`。 |
| `DELETE /api/v1/sessions/{client_id}` | 删除离线会话、离线队列、交换记录与路由（`204`）；在线时返回 `409 session_online`；不存在返回 `404`。 |
| `GET/HEAD /api/v1/retained` | 按主题排序的保留消息元数据：`topic`、`qos`、`payload_bytes`、`expires_in_seconds`；不返回载荷。 |
| `DELETE /api/v1/retained?topic=<encoded>` | 删除指定保留主题并释放配额（`204`）；参数缺失/非法返回 `400`，主题不存在返回 `404`。 |

不支持的方法返回 `405` 并携带对应路由的 `Allow` 头；未知路由返回 `404`；存储失败返回
`500 internal_error`，不回显内部详情。

### Prometheus、健康检查与原生 OTLP 导出

无论是否启用原生 OTLP，既有 Prometheus 与健康端点均保持可用。配置 `[otlp]` 后 broker
可直接通过 OTLP/HTTP protobuf 导出：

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

broker 向 `endpoint`（保留基础路径后追加）下的 `/v1/metrics`、`/v1/logs`、`/v1/traces`
发送 `application/x-protobuf` 请求。指标包含已记录的 `mqtt_*` 与 `$SYS` 样本并保留
标签；日志携带结构化 tracing 事件（含重载结果）；链路携带连接与运维请求 span。
header 值与 endpoint 内嵌凭据在 `Debug` 与诊断中脱敏。HTTPS 使用内置公共根证书或
配置的 `tls_ca`，不提供跳过证书校验选项。
非法 endpoint、全部信号关闭、非法间隔/超时/header、不可读或无效 CA 材料会在监听器
绑定前导致启动失败。导出失败只记录不含凭据的告警，不阻塞 MQTT 或健康检查，使用有界
队列并在下一周期重试。`[otlp]` 变更需重启。启用 OTLP 指标时，即使没有 `--metrics` 或
`--ops-listen` 也会安装指标记录器。`/metrics` 与健康端点行为不变；未配置 `[otlp]` 时
不建立任何 OTLP 连接。

`deploy/otel-collector.yml` 是独立的 OpenTelemetry Collector Contrib 配置，同时包含抓取
`http://127.0.0.1:9090/metrics` 的 Prometheus receiver 与监听 `127.0.0.1:4318` 的
OTLP/HTTP receiver，并将 metrics、logs、traces 管线接入 `debug` exporter。生产环境
请替换 exporter：

```bash
otelcol-contrib --config deploy/otel-collector.yml
curl -fsS -H "Authorization: Bearer $(cat /etc/mqtt-rs/ops-token)" https://127.0.0.1:9090/healthz
curl -fsS -H "Authorization: Bearer $(cat /etc/mqtt-rs/ops-token)" https://127.0.0.1:9090/metrics | head
```

### 可执行验收检查

```bash
cargo test -p rs-mqtt-cli --test ops --test reload --test observability --locked
cargo test -p rs-mqtt-broker --all-features ops --locked
cargo test -p rs-mqtt-broker --example external_auth --all-features
uv run --no-project python scripts/operations_smoke.py --mqtt target/debug/mqtt.exe
uv run --no-project python -m unittest scripts.tests.test_operations_docs
```

`operations_smoke.py` 启动带认证 HTTPS 运维与假 OTLP 接收端的真实 broker，在真实发布后
检查 `/healthz`、`/readyz`、实时 `/metrics`、认证后的管理列表/删除调用以及原生 OTLP
请求。Collector 配置以独立 `otelcol-contrib` 配置提供，可按部署环境调整 receiver、
目标地址与 exporter。
