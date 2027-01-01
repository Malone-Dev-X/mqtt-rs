---
title: "$SYS 系统主题"
lang: zh-CN
description: "通过 $SYS 系统主题观测 mqtt-rs broker 的连接数、消息与字节计数。"
tags:
  - docs
status: new
---

## `$SYS` 系统主题

broker 周期采集并发布系统指标到 `$SYS/#`（MQTT 3.1/3.1.1/5.0；A4）。客户端订阅 `$SYS/#` 即收。

### 可用主题

| 主题 | 含义 |
|---|---|
| `$SYS/broker/connections` | 当前活动连接数 |
| `$SYS/broker/messages/received` | 累计接收消息数 |
| `$SYS/broker/messages/sent` | 累计发送消息数 |
| `$SYS/broker/bytes/received` | 累计接收字节数 |
| `$SYS/broker/bytes/sent` | 累计发送字节数 |

### Prometheus 端点

在 TOML 配置 `ops_listen` 或传入 `--ops-listen <ADDR>` 可通过可选 HTTP 运维端点暴露这些计数。
`GET /metrics` 返回 Prometheus 文本格式，包含相同的实时 `$SYS` 数值与已记录的 `mqtt_*`
序列（保留标签）：

| `$SYS` 主题 | Prometheus 样本 |
| --- | --- |
| `$SYS/broker/connections` | `mqtt_sys_connections`（gauge） |
| `$SYS/broker/messages/received` | `mqtt_sys_messages_received_total` |
| `$SYS/broker/messages/sent` | `mqtt_sys_messages_sent_total` |
| `$SYS/broker/bytes/received` | `mqtt_sys_bytes_received_total` |
| `$SYS/broker/bytes/sent` | `mqtt_sys_bytes_sent_total` |

指标端点读取 broker 实时状态，而 `$SYS` 消息按系统主题周期间隔发布。运维端点默认关闭；
配置 `ops_auth_token_file` 后 `/metrics` 等全部路径要求 Bearer 认证，`ops_tls_cert`/
`ops_tls_key` 提供 HTTPS。它同时提供 `/healthz`、`/readyz`、需认证的 `/api/v1` 管理路由
以及可选原生 `[otlp]` 导出；详见[运维指南](../guides/operations.md)、
[配置](../guides/configuration.md)与[架构](../explanation/architecture.md#_5)。

### 订阅

```bash
./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 '$SYS/#' --count 5
# 输出样例：
# $SYS/broker/connections 1
# $SYS/broker/messages/received 12
# ...
```

- `$` 前缀主题对首层通配符免疫：`#` 或 `+/...` 不会命中 `$SYS/...`（须显式 `$SYS/#`），
  符合 OASIS 系统主题隔离。
- `$SYS` 为 broker 保留命名空间：客户端发布或 Will 主题以 `$SYS` 开头时将被拒绝。
  MQTT 5 返回 PUBACK／PUBREC `NotAuthorized`；MQTT 3 完成确认握手但不投递。
  被拒绝的发布不会路由、入队或保存为保留消息。
- 采集/发布循环：`system_topic_loop`（可配 `expiry_sweep_interval` 同款周期）；在线投递，离线不队列。

### 实现

`crates/mqtt-broker/src/sys_topic.rs`（路径常量 + 后台发布循环）；4 个原子计数器在
`broker_shared`，分别计发布 ACL 接受的应用消息（含 Will）及成功写出的 PUBLISH
（含系统主题和重放）。入队尝试不计发送，字节仅指载荷、不含 MQTT 头及传输帧。
发送不等于确认；完整[计数边界](../explanation/architecture.md#_5)见架构说明。

### 相关

- [架构](../explanation/architecture.md)：可观测性（必含指标清单）。
- [协议合规](../explanation/conformance.md)：A4 `$SYS` 主题。
