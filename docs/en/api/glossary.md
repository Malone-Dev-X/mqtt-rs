---
title: "Glossary"
description: "English and Simplified Chinese terminology used across the mqtt-rs documentation."
tags:
  - docs
status: new
---

## Glossary

| English | 简体中文 | Protected spelling / usage |
| --- | --- | --- |
| retained message | 保留消息 | `retain`; empty retained payload deletes the value / 空保留载荷删除保留值 |
| Will / Last Will | 遗嘱 | `LastWill`, `WillDelayInterval` |
| session | 会话 | `Session`, `SessionExpiryInterval` |
| acknowledgment | 确认 | `PUBACK`, `PUBREC`, `PUBREL`, `PUBCOMP`, `SUBACK` |
| inflight message | 未确认消息 | `inflight`; preserve identifiers / 保留标识符 |
| shared subscription | 共享订阅 | `$share/{group}/{filter}` |
| backpressure | 背压 | Bounded queues / 有界队列 |
| topic name | 主题名 | `TopicName`; no wildcard / 禁通配符 |
| topic filter | 主题过滤器 | `TopicFilter`, `+`, `#` |
| payload | 载荷 | `payload`; bytes are not translated / 字节不翻译 |
| broker | broker（消息代理） | `broker` command token remains literal / 命令标识不变 |
| client | 客户端 | `Client`, `AsyncClient` |
| fanout | 扇出 | `fanout`, `published × fanout` |
| subscription identifier | 订阅标识符 | `SubscriptionIdentifier` |
| topic alias | 主题别名 | `TopicAlias`, `TopicAliasMaximum` |
| reason code | 原因码 | `ReasonCode`; enum names and values unchanged / 枚举名与值不变 |
| receive maximum | 接收上限 | `ReceiveMaximum` |
| clean start | 全新启动 | `CleanStart`; distinguish `clean_session` / 区分旧版会话标志 |
| mutual TLS | 双向 TLS | `mTLS`, `--tls-client-ca` |
| locale | 区域设置 | `LC_ALL`, `LC_MESSAGES`, `LANG`, `LANGUAGE` |
| language | 语言 | `en`, `zh-CN`, `--lang`, `MQTT_LANG` |
| source of truth | 单一事实源 | `.pyi` signatures and actual Rust declarations / 存根签名与实际 Rust 声明 |

Identifiers, command flags, config keys, topics, payloads, property names, protocol
acronyms, machine labels, and enum values remain literal in both languages.

标识符、命令选项、配置键、主题、载荷、属性名、协议缩写、机器输出标签及枚举值在两种语言中保持原样。
