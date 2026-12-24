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
- 采集/发布循环：`system_topic_loop`（可配 `expiry_sweep_interval` 同款周期）；在线投递，离线不队列。

### 实现

`crates/mqtt-broker/src/sys_topic.rs`（路径常量 + 后台发布循环）；4 个原子计数器在
`broker_shared`，分别计发布 ACL 接受的应用消息（含 Will）及成功写出的 PUBLISH
（含系统主题和重放）。入队尝试不计发送，字节仅指载荷、不含 MQTT 头及传输帧。
发送不等于确认；完整[计数边界](../explanation/architecture.md#_5)见架构说明。

### 相关

- [架构](../explanation/architecture.md)：可观测性（必含指标清单）。
- [协议合规](../explanation/conformance.md)：A4 `$SYS` 主题。
