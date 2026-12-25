---
title: "实现能力对比"
lang: zh-CN
description: "对照其他 MQTT 协议库、编解码器、客户端、CLI 与 Paho，比较 mqtt-rs 组件与 API。"
tags:
  - docs
status: new
---

## 实现能力对比

本页从职责、协议、运行模型与 API 行为比较 MQTT 实现，帮助选择可以复用的组件。
同名表示术语相似，不代表项目之间存在继承、兼容或替代关系。
外部证据核对于 2026-11-27：Rust 包按下列发布版本，Paho 按官方 Python 2.x 文档；
本项目按当前 `0.1.0` 候选源码及本地测试。

### 组件处于哪一层

| 实现 | 主要职责 | 与本项目的对应关系 |
| --- | --- | --- |
| akasamq `mqtt-proto 0.4.0` | MQTT 3.1、3.1.1、5.0 类型与同步／异步编解码，支持 `no_std` | 范围跨本项目 `mqtt-proto` 与 `mqtt-codec`；没有据此确认完整客户端或 broker |
| actix `mqtt-codec 0.3.0` | 报文类型与 Actix 编解码器，包描述为 MQTT 3.1.1 | 与本项目 `mqtt-codec` 的编解码职责重叠；依赖 `actix-codec 0.2`、`bytes 0.5` |
| Galhad `mqtt-client 0.0.0` | 该发布包的 `src/lib.rs` 只有 `2 + 2 == 4` 模板测试 | 该版本没有可供对比的 MQTT 客户端实现，不能从包名推断能力 |
| cyloncore `mqtt-cli 0.1.0` | 基于 rumqttc 的 MQTT 5 命令行客户端 | `pub`／`echo` 与本项目发布／订阅重叠；另有 `list` 收集观察到的主题 |
| Eclipse Paho Python 2.x | Python MQTT 客户端、网络循环与回调 | 直接对应本项目 `pyrs_mqtt` 的客户端用途；不提供 MQTT broker |
| 本项目 mqtt-rs | 协议类型、编解码、会话状态机、路由、传输、broker、客户端、CLI、Python 绑定 | 覆盖多个层次，需要按具体组件比较 |

本项目的 Rust Cargo package 使用 `rs-mqtt-*` 名称；本页表格中的短名指源码组件。
library target/import 名保留为 `mqtt_proto` 等，CLI 可执行文件为 `mqtt`；
Python 发行包和导入名分别为 `pyrs-mqtt` 与 `pyrs_mqtt`。

akasamq 的库与本项目都支持三个协议版本和 `no_std` 核心；差异在组件边界与 I/O 接口，
不能把 `no_std` 写成本项目独有的能力。本项目当前仅对 `mqtt-proto`、`mqtt-session`
提供 `no_std + alloc` 门禁；`mqtt-codec` 使用 `std` 和 `tokio-util`，
`--no-default-features` 本身不证明它能在无标准库目标上构建。

Actix 编解码器发布版本的元数据较旧，不足以证明整个 Actix MQTT 生态停止维护；
本页只比较 `mqtt-codec 0.3.0`，也不把它等同于整个 `actix-mqtt` 项目。

### CLI：实际能做什么

| 能力 | cyloncore `mqtt-cli 0.1.0` | 本项目 `mqtt` |
| --- | --- | --- |
| 发布／订阅 | `pub` 发布消息、`echo` 打印订阅消息；源码使用 QoS 1 | `pub`／`sub`，支持选择 QoS |
| 发现主题 | `list` 订阅 `#`，收集观察到的主题；不是 broker 主题目录查询 | 可用 `sub` 观察匹配主题；没有等同的 `list` 子命令 |
| 协议引擎 | 使用 `rumqttc::v5`；不是独立 MQTT 引擎 | 使用同仓 Rust 客户端、编解码和会话模块 |
| 内置 broker | 该版本主程序没有 broker 子命令 | `broker`，含认证、TLS 配置及可选 redb 存储 |
| 压测与运维 | 该版本主程序没有对应子命令 | `bench`、`config`、`auth-hash`、`completions` |

如果只需一个轻量客户端，独立 CLI 的功能范围可能已经足够。
本项目把本地 broker、客户端和压测放在同一二进制中，适合端到端调试；
这不代表本项目在性能或稳定性上已胜过外部 CLI。

### Python：和 Paho 类似在哪里

两者都用于连接 broker、发布、订阅和处理回调；两者均覆盖 MQTT 3.1、3.1.1、5.0，
以及 QoS 0／1／2、遗嘱、保留消息和 TLS。区别主要是实现、循环管理与完成语义。

| 维度 | Eclipse Paho Python 2.x | 本项目 `pyrs_mqtt` |
| --- | --- | --- |
| 实现 | Python 客户端实现 | PyO3 绑定 Rust／Tokio 客户端引擎；不是 Paho 包装层 |
| 网络循环 | 应用使用 `loop_start()`、`loop_forever()` 或外部循环接口 | 后台驱动处理网络和事件；网络事件可触发后台回调，部分回调在 API 调用路径触发 |
| 订阅完成 | `subscribe()` 返回 `(result, mid)`；通过 `on_subscribe` 的相同 `mid` 确认 SUBACK | `subscribe()` 等待匹配的成功 SUBACK；拒绝、断连或 10 秒超时会报错 |
| 发布完成回调 | QoS 1／2 的 `on_publish` 在收到 PUBACK／PUBCOMP 后触发 | `on_publish(Message)` 在后台于 QoS 0 成功写出、QoS 1 成功 PUBACK 或 QoS 2 成功 PUBCOMP 后触发；publish 返回接收状态 |
| asyncio | 提供 socket 回调与 `loop_read/write/misc` 接入外部循环，有 asyncio 示例 | `AsyncClient` 的 connect/publish/subscribe/subscribe_many/unsubscribe/disconnect 为原生 asyncio 协程，`Events.next()` 可 await 且支持 `async for`；配置访问器与阻塞 `Client` 保持同步外观 |
| 传输 | 官方提供 TCP、TLS、WebSocket 及部分平台 Unix socket 支持 | 传输层有 TCP／TLS／WebSocket；本地 Python TCP、TLS、mTLS 有测试，公网 TCP／TLS／WS／WSS 矩阵（2026-12-14，72/72）见[互操作](interop.md) |
| 进程重启后的客户端状态 | 官方列明 `clean_session=False` 会话仅保存在内存，重建进程会丢失 | 客户端在内存中跨网络重连保留未完成交换与队列；Session Present 恢复阶段／编号，新会话重新发布应用消息；broker redb 不提供客户端磁盘持久化 |
| 包与平台 | 成熟的独立 Python 客户端生态；具体版本需按官方发布说明核对 | 当前候选本地验证 Windows CPython 3.9 与 3.15t；Linux／macOS 产物尚待验证 |

方法名称相似不代表可以直接替换。构造参数、回调签名、返回值、异常与订阅完成时机
需要逐项迁移；尤其不能把 Paho 的 `MQTT_ERR_SUCCESS` 返回值当成 broker 已接受订阅。
`AsyncClient` 的 I/O 与事件接口可 await，配置、回调访问器及同步 `Client` 保持原有同步外观。

客户端 QoS 2 处理和单次测试通过都不能证明应用端在任意崩溃后仍有端到端恰好一次保证。
两者之间也没有统一工作负载、硬件和参数下的性能数据，因此本页不比较吞吐或延迟高低。

### 选型与验证证据

- 需要协议类型与编解码组件：比较版本覆盖、`no_std` 目标与运行时依赖，
  akasamq 的库和本项目核心模块都值得按这些维度评估。
- 需要 Python MQTT 客户端：Paho 是直接的功能参照；采用本项目时应特别核对后台线程、
  SUBACK 等待行为和当前平台验证范围。
- 需要同仓 broker、Rust 客户端、Python 绑定与命令行工具联调：这是本项目的主要组合能力。
- 本地候选证据为 Rust 全功能测试 240 项通过，Python 3.9 与 3.15t 各 101 项通过、
  13 项跳过。公共网络测试默认跳过，不能据此声称已完成公网传输或长期生产验证。

本地测试入口与覆盖范围见[互操作](interop.md)、[协议合规性](conformance.md)
和 [Python API 参考](../api/python.md)。

### 来源

1. [akasamq mqtt-proto 0.4.0：说明与依赖](https://crates.io/crates/mqtt-proto/0.4.0)，
   [发布包 README](https://docs.rs/crate/mqtt-proto/0.4.0/source/README.md)。
2. [Actix mqtt-codec 0.3.0：API 与依赖](https://docs.rs/mqtt-codec/0.3.0/mqtt_codec/)。
3. [Galhad mqtt-client 0.0.0：发布包 lib.rs](https://docs.rs/crate/mqtt-client/0.0.0/source/src/lib.rs)。
4. [cyloncore mqtt-cli 0.1.0：发布包 main.rs](https://docs.rs/crate/mqtt-cli/0.1.0/source/src/main.rs)，
   [依赖](https://crates.io/crates/mqtt-cli/0.1.0/dependencies)。
5. [Paho Python 官方 README](https://github.com/eclipse-paho/paho.mqtt.python)，
   [客户端 API](https://eclipse.dev/paho/files/paho.mqtt.python/html/client.html)，
   [网络循环与已知限制](https://eclipse.dev/paho/files/paho.mqtt.python/html/)。
