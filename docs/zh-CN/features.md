---
title: "功能特性"
lang: zh-CN
description: "了解 mqtt-rs 的核心能力：MQTT 3.1、3.1.1、5.0、Broker、Client、CLI、Python 绑定、传输、持久化、安全与本地化。"
tags:
  - docs
status: new
---

## 功能特性

`mqtt-rs` 是单机 MQTT 引擎（Rust），包含 Broker、Client、CLI 与 Python 绑定，
共用协议与路由 crate。

### 协议覆盖

| 版本 | 选择方式 | 核心行为 |
| --- | --- | --- |
| MQTT 3.1 | `"3.1"` 或 `"3"` | legacy `MQIsdp` 协议级别 3 |
| MQTT 3.1.1 | `"3.1.1"` 或 `"4"` | 默认 `MQTT` 协议级别 4 |
| MQTT 5.0 | `"5.0"` 或 `"5"` | Properties、Reason Codes、流控、会话字段、订阅标识符、Topic Alias、Retain Handling 与增强认证 |

各特性领域的实现路径与回归测试映射见[协议合规](explanation/conformance.md)。

### 组件

<div class="grid cards" markdown>

- :material-server: **Broker** —— 连接 Actor、订阅路由、保留消息、会话、遗嘱、离线队列、ACL、TLS／mTLS、限速与可选 redb 持久化。
- :material-swap-horizontal: **客户端引擎** —— 重连、有界离线缓存、有序发布、QoS 状态机与事件流。
- :material-console: **CLI（`mqtt`）** —— `broker`、`pub`、`sub`、`bench`、`config`、`auth-hash` 与 `completions`，stdout 只输出业务数据。
- :material-language-python: **Python（`pyrs_mqtt`）** —— `Client`、`AsyncClient`、`Events`、`Message`、`SubscribeOptions`、一次性 `publish` helper、回调与类型存根。

</div>

### 传输与安全

- 监听器与客户端 URI 支持 `mqtt://`、`mqtts://`、`ws://` 与 `wss://`。
- TLS 基于 rustls，支持仅 CA 校验与可选双向 TLS（`--tls-client-ca`）。
- 认证档案保存由 `mqtt auth-hash` 生成的加盐迭代 SHA-256 条目并可带用户组；加载时拒绝明文密码条目。
- `--acl-file` 支持主体与用户组规则且拒绝优先；自定义 Rust 认证器可通过
  `Authenticator::identity_groups` 或 builder 监听器注入提供用户组。
- TOML 热重载监听认证、ACL、TLS 依赖文件内容并原子应用有效变更；无效/缺失依赖保留上一策略。
- `--production` 强制显式授权、监听器策略以及非回环运维端点的令牌/TLS。
- 可选运维端点支持 Bearer 鉴权、HTTPS 与需认证的客户端/会话/保留消息管理路由；原生
  `[otlp]` 导出 OTLP/HTTP protobuf 指标、日志与链路，同时保留 Prometheus 与健康端点。
- 诊断对 URI 用户信息及 password/token/secret/API-key 关联值脱敏，同时保持 MQTT 原因码与异常类等机器接口不变。

部署清单见[认证与 TLS](guides/auth-tls.md)与[安全态势](explanation/security-posture.md)。

### 可靠性与资源上限

- QoS 1／2 发布完成跟踪 PUBACK、PUBREC／PUBREL／PUBCOMP 与拒绝确认；`subscribe()` 与 `unsubscribe()` 等待匹配确认。
- 有界队列覆盖离线发布、出站投递、保留存储、遗嘱、Python 事件与回调工作线程。
- 可选 `redb` 持久化跨重启保存会话、保留消息、离线队列与延迟遗嘱状态。

上限默认值见[架构](explanation/architecture.md)，存储配置见[持久化](guides/persistence.md)。

### 本地化

CLI `--lang auto|en|zh-CN` 与 Python `language="en|zh-CN|auto"` 选择诊断语言，
不改变命令标识、主题数据、异常类或退出码。详见[本地化](api/localization.md)。

### 性能

- `mqtt bench` 度量吞吐、延迟、随机流与多进程发布者。
- Rust 微基准通过 CodSpeed 运行 Divan 兼容基准；Python 绑定微基准使用 `pytest-codspeed`。
- 历史实测数据与未验证 SLO 条件保留在[性能报告](performance/report.md)。

### 下一步

- [安装](installation.md)与[快速开始](quick-start.md)。
- [用户指南](guides/cli.md)与 [API 参考](api/rust.md)。
- [架构](explanation/architecture.md)与[协议合规](explanation/conformance.md)。
