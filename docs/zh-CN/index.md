---
title: "mqtt-rs"
lang: zh-CN
description: "mqtt-rs 首页：单机 MQTT 3.1、3.1.1、5.0 引擎，基于 Rust 构建，包含 Broker、Client、CLI 与 Python 绑定。"
tags:
  - docs
status: new
---

<div class="hero" markdown>

## mqtt-rs

<p><strong>单机 MQTT 引擎（Rust），包含 Broker、Client、CLI 与 Python 绑定。</strong></p>

[:material-rocket-launch: 开始使用 :material-arrow-right:](quick-start.md){ .md-button .md-button--primary }
[:material-code-braces: 浏览 API 参考](api/rust.md){ .md-button }
[:fontawesome-brands-github: 在 GitHub 上查看](https://github.com/Malone-Dev-X/mqtt-rs){ .md-button }

<div class="badges" markdown>

- :material-check-decagram: MQTT 3.1 / 3.1.1 / 5.0
- :material-server-network: Broker + Client
- :material-console: `mqtt` CLI
- :material-language-python: Python 3.9+
- :material-shield-lock: TLS / mTLS / WS / WSS
- :material-database: 可选 redb 持久化

</div>

</div>

### 为什么选择 mqtt-rs？

- **同一 workspace 的完整技术栈** —— 协议类型、编解码器、会话状态机、路由器、传输层、Broker、Client、CLI 与 Python 绑定共用一套经过测试的实现。
- **协议覆盖** —— 支持 MQTT 3.1（legacy）、3.1.1 与 5.0，包含 Properties、Reason Codes、流控、共享订阅、遗嘱、保留消息、增强认证、Topic Alias 与 Retain Handling。
- **清晰的部署边界** —— 本地默认配置安全易用，提供 `--production` 守卫、加盐哈希认证档案、ACL 文件、TLS／mTLS 以及可选 redb 持久化。
- **本地化诊断** —— CLI 与 Python 共用类型化 Rust 错误变体，提供英文与简体中文消息，并对原因链进行凭据脱敏。

### 核心特性

<div class="grid cards" markdown>

- :material-server: **单机 Broker** —— MQTT 3.1、3.1.1、5.0 路由、保留消息、会话、共享订阅、遗嘱、资源上限与可选持久化。
- :material-swap-horizontal: **客户端引擎** —— 重连、有界离线缓存、有序发布、确认状态机与事件流。
- :material-console: **CLI** —— `broker`、`pub`、`sub`、`bench`、`config`、`auth-hash` 与 `completions`，保持稳定退出码与 stdout 纪律。
- :material-language-python: **Python 绑定** —— 同步 `Client`、`AsyncClient`、`Events`、回调、TLS／mTLS、`publish.single/multiple` 与类型存根。
- :material-lan-connect: **传输层** —— TCP、TLS（`mqtts://`）、WebSocket（`ws://`）与安全 WebSocket（`wss://`），包含 mTLS。
- :material-database: **持久化** —— 可选 `redb` 后端保存会话、保留消息、离线队列与崩溃恢复状态。
- :material-bug-check: **协议合规** —— 实现路径与回归测试映射，并保留 fuzz／soak 基线。
- :material-translate: **本地化** —— `--lang`／`language=` 支持英文与简体中文，不改变机器接口。
- :material-speedometer: **性能门禁** —— `mqtt bench`、CodSpeed／Divan 微基准与 `pytest-codspeed` 测量。

</div>

### 快速开始 { #tutorial }

=== "Rust CLI"

    ```bash title="构建并启动 broker"
    cargo build -p rs-mqtt-cli
    ./target/debug/mqtt broker --listen mqtt://127.0.0.1:1883
    ```

    ```bash title="发布与订阅"
    ./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 'sensors/#' --qos 1
    ./target/debug/mqtt pub -u mqtt://127.0.0.1:1883 sensors/temp 22.5 --qos 1
    ```

=== "Python"

    ```python title="同步客户端"
    import pyrs_mqtt

    c = pyrs_mqtt.Client("mqtt://127.0.0.1:1883", client_id="py-1")
    c.set_on_message(lambda m: print(m.topic, m.payload))
    c.connect()
    c.subscribe("sensors/+", {"qos": 1})
    c.publish("sensors/1", b"22.5", qos=1)
    ```

### 架构一览

| Crate | Target | 职责 |
| --- | --- | --- |
| `rs-mqtt-proto` | `mqtt_proto` | 协议值对象与校验；`no_std + alloc` |
| `rs-mqtt-codec` | `mqtt_codec` | 帧编解码与 `tokio-util` Codec |
| `rs-mqtt-session` | `mqtt_session` | 连接状态机；`no_std + alloc` |
| `rs-mqtt-router` | `mqtt_router` | 订阅 Trie、保留索引、共享匹配 |
| `rs-mqtt-transport` | `mqtt_transport` | TCP／TLS／WebSocket 字节流与监听器 |
| `rs-mqtt-broker` | `mqtt_broker` | Broker Actor、注册表、存储、认证与 ACL |
| `rs-mqtt-client` | `mqtt_client` | 重连、离线缓存与事件流 |
| `rs-mqtt-cli` | `mqtt` binary | 命令行工具 |
| `rs-mqtt-py` | `pyrs_mqtt` | PyO3 同步／asyncio Python 绑定 |
| `rs-mqtt-i18n` | `mqtt_i18n` | 嵌入式本地化资源 |

### 浏览文档

<span id="how-to-guides"></span><span id="explanation"></span><span id="reference"></span>

<div class="grid cards" markdown>

- :material-rocket-launch: **入门指南** —— [安装](installation.md)、[快速开始](quick-start.md)与[功能特性](features.md)。
- :material-book-open-variant: **用户指南** —— [认证与 TLS](guides/auth-tls.md)、[共享订阅](guides/shared-subs.md)、[持久化](guides/persistence.md)、[CLI](guides/cli.md)与[配置文件](guides/configuration.md)。
- :material-code-braces: **API 参考** —— [Rust API](api/rust.md)、[Python API](api/python.md)、[本地化](api/localization.md)与[词汇表](api/glossary.md)。
- :material-chart-line: **性能** —— [基准测试](performance/benchmarks.md)与[性能报告](performance/report.md)。
- :material-sitemap: **设计说明** —— [架构](explanation/architecture.md)、[协议合规](explanation/conformance.md)、[安全态势](explanation/security-posture.md)与[互操作](explanation/interop.md)。
- :material-history: **历史与元信息** —— [架构决策](adr/index.md)、[发布证据](history/releases.md)、[更新日志](changelog.md)与[许可证](license.md)。

</div>
