---
title: "更新日志"
lang: zh-CN
description: "mqtt-rs 重要变更，包括 0.1.0 发布候选摘要与仓库变更日志链接。"
tags:
  - docs
status: new
---

## 更新日志

`0.1.0` 为首次发布候选，尚未创建公开发布 tag。完整逐条记录维护在仓库
[CHANGELOG.md](https://github.com/Malone-Dev-X/mqtt-rs/blob/main/CHANGELOG.md)。

### 0.1.0 — 发布候选

#### MQTT 5 增强认证

- **1.0 前源码不兼容变更**：`Authenticator::auth_challenge` 返回类型从 `AuthResult` 改为
  `AuthReply`，用于携带挑战与最终证明。穷举匹配须处理五个新增的 `ClientError` 变体，
  详见 [Rust 迁移说明](api/rust.md)。
- Rust 与 Python 客户端可调用 `reauthenticate()` 发起重认证，总时限为 10 秒。
  Python `Client` 和 `AsyncClient` 均可通过 `set_enhanced_auth` 配置会话工厂。

#### 本地化诊断与错误原因

- 按类型化 Rust 变体本地化已知 CLI／Python 错误，覆盖编解码、会话、传输、TLS、broker 与协议详情。
- 对动态诊断值及展示原因脱敏：隐藏 URI 用户信息以及 authorization、password、token、secret、API-key 关联值。
- 认证／ACL 与增强认证失败保持通用说明；异常类、原因顺序、MQTT 数据、原因码以及 `no_std` 核心支持保持不变。

#### 包含组件

- Rust MQTT 协议类型、帧编解码器、会话状态机、订阅路由器、TCP／TLS／WebSocket 传输、broker 引擎与客户端引擎。
- `mqtt` CLI：broker、发布、订阅、压测、配置档案、认证哈希与 shell 补全。
- `pyrs-mqtt` Python 发行包：`Client`、`AsyncClient`、回调、消息事件、TLS／mTLS、发布辅助函数、本地化与类型存根。
- MQTT 3.1（`MQIsdp/3`）、3.1.1（`MQTT/4`）与 5.0（`MQTT/5`）选择。

#### 正确性与可靠性

- 订阅与退订等待匹配的成功 SUBACK／UNSUBACK；Python 事件泵在等待期间继续消费消息。
- 连接协商执行 CONNACK Maximum QoS、保留／通配符／共享订阅能力与订阅标识符可用性检查。
- MQTT 5 增强认证使用连接自有的挑战／应答交换；拒绝畸形报文、超长载荷与非法确认。
- 有界预算覆盖会话、离线队列、保留消息、遗嘱、Python 事件队列与回调工作线程。
- 可选 `redb` 持久化恢复会话、保留消息、离线队列与延迟遗嘱状态。

#### 验证与发布条件

- workspace Rust 测试、Python wheel、隔离安装、CLI 归档与 Cargo 包在本地验证；带日期记录与未验证条件见[发布证据](history/releases.md)。
- 参考硬件 SLO 与长时浸泡在交付环境仍标注「未验证」；公开包上传权限仍待确认。
