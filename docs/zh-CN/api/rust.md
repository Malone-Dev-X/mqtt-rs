---
title: "Rust API"
lang: zh-CN
description: "mqtt-rs Rust API 参考：crate 矩阵、源码驱动的公开声明、类型化错误与示例。"
tags:
  - docs
status: new
---

## Rust API

运行 `cargo doc --workspace --no-deps` 生成完整的规范英文 Rustdoc，输出为
`target/doc/<target>/index.html`。下表列出包名、target 与职责；下方声明在构建时直接读取
实际 Rust 定义。声明中出现的私有实现细节不因此成为公开接口；完整成员级参考以 Rustdoc 为准。

<a id="library-facades"></a>
### 库级 facade 与兼容性

每个 Rust 库 crate 的 crate-root 是其受支持的稳定 facade；所有受支持类型、trait、函数、常量和错误
均可从 crate-root 路径访问。子模块默认私有，仅以下已文档化的高级路径保持公开：
`mqtt_broker::{ops,otlp,store,store_redb}` 与
`mqtt_proto::{packet,properties,topic,reason,validate,error}`；这些模块中的所有公开项同时从
crate-root 再导出。原实现路径如 `mqtt_codec::decode`、`mqtt_session::session`、
`mqtt_router::trie`、`mqtt_client::event`、`mqtt_transport::uri`、`mqtt_broker::actor` 与
`mqtt_proto::qos` 已私有化，请改用 crate-root 导入受支持项。

各 crate 的 `lib.rs` 记录职责、入口、feature 行为（`mqtt_proto` 与 `mqtt_session` 的
`std`/`no_std`；`mqtt_broker` 的 `redb-store`）以及经过编译校验的 quickstart：

- `mqtt_proto`：构造报文以及经过校验的主题、属性、QoS 与原因码等值。
- `mqtt_codec`：编解码帧，或将 `MqttCodec` 适配到 Tokio。
- `mqtt_session`：用事件与注入的 `Instant` 驱动 `Session::handle`。
- `mqtt_router`：注册订阅并匹配接收者。
- `mqtt_transport`：解析 URI 并连接或监听。
- `mqtt_client`：配置、连接并消费事件。
- `mqtt_broker`：校验配置、构建共享状态并运行连接或运维端点。
- `mqtt_i18n`：解析语言并使用 localizer 格式化消息。

8 个库 crate 的全部公开枚举均标记 `#[non_exhaustive]`。下游匹配须保留通配分支，包括协议值、
事件、结果与错误；在 1.0 之前的策略下，新增变体因此属于非破坏性变更。公开结构体字面量构造与
路径重命名仍属于 1.0 前源码破坏性变更，会在本文档记录。

### 包矩阵

| Cargo package | Rust target | 职责 |
| --- | --- | --- |
| `rs-mqtt-proto` | `mqtt_proto` | 协议值对象与校验；零 I/O，`no_std + alloc` |
| `rs-mqtt-codec` | `mqtt_codec` | 帧编解码与 tokio-util Codec，无业务逻辑 |
| `rs-mqtt-session` | `mqtt_session` | 注入时间的连接状态机，`no_std + alloc` |
| `rs-mqtt-router` | `mqtt_router` | 订阅 Trie、保留索引、共享匹配 |
| `rs-mqtt-transport` | `mqtt_transport` | TCP／TLS／WS 字节流与监听器 |
| `rs-mqtt-broker` | `mqtt_broker` | Actor、注册表、存储、认证／ACL |
| `rs-mqtt-client` | `mqtt_client` | 重连、有界离线缓存、事件流 |
| `rs-mqtt-py-core` | `mqtt_py_core` | Python 绑定内部纯逻辑，不单独作为 Python API 发布 |
| `rs-mqtt-cli` | `mqtt` binary | broker/pub/sub/bench/config/auth-hash/completions；见 [CLI 参考](../guides/cli.md) |
| `rs-mqtt-py` | `pyrs_mqtt` | PyO3 同步／asyncio 绑定；见 [Python 参考](python.md) |
| `rs-mqtt-i18n` | `mqtt_i18n` | std 专用嵌入式本地化资源与不可变语言上下文 |

### Python 边界

`Client` 支持 connect/publish/subscribe/subscribe_many/unsubscribe/disconnect、Paho 风格循环方法、
回调设置、TLS、超时／退避、凭据及遗嘱。`AsyncClient` 的
connect/publish/publish_properties/subscribe/subscribe_many/unsubscribe/disconnect 为原生
asyncio 协程；配置、回调访问器、属性与 `events()` 保持同步。`Events.next()` 为可 await 方法，
`Events` 支持 `async for`。一次性辅助函数通过 `pyrs_mqtt.publish.single/multiple` 调用。
唯一签名来源与每个成员的中英说明见 [Python 参考](python.md)。

构建：`maturin build -m crates/mqtt-py/Cargo.toml`；安装兼容 wheel：
`uv pip install target/wheels/pyrs_mqtt-*.whl`。

### 示例

- Rust：`crates/mqtt-client/examples/{basic_pubsub,event_pump,mqtt31}.rs`、
  `crates/mqtt-broker/examples/{soak,retained_perf,enhanced_auth,external_auth}.rs`。
- Python：`examples/python/{sync_example,async_example,pub_sub_retain,pub_sub_lwt,pub_sub_shared,pub_sub_mqtt31,pub_sub_mqttv5,pub_sub_tls}.py`。
- 互操作：`examples/interop_paho.py`、`examples/cli/quickstart.sh`、`examples/bench_mpub.sh`。
- 完整清单、前置条件和运行方式见仓库 `examples/README.md`。
- [快速开始](../quick-start.md)；各 crate 的 `lib.rs` Rustdoc 包含 quickstart 与库级契约。

### MQTT 5 增强认证

broker 通过可选的 `Authenticator::begin_enhanced_auth` 工厂为首次握手创建 `EnhancedAuthSession`。
client 导出 `EnhancedAuth` 和 `AuthSession`，其中 `initial_data`、`respond`、`finish`
均须实现。最终校验先于 Session 恢复和 `Connected`，每次尝试由工厂创建新状态。
报文校验、数据上限、期限、取消及可运行示例见[认证指南](../guides/auth-tls.md)。

`ClientConfig` 新增 `enhanced_auth: Option<EnhancedAuth>`，默认 `None`。Builder 和
`..Default::default()` 构造路径仍可使用，完整结构体字面量须补充该字段。
MQTT 3.1／3.1.1 组合在网络访问及工厂调用前拒绝增强认证。

**1.0 前源码兼容性变更**：覆盖 `Authenticator::auth_challenge(&self, identity: &Identity, data: &[u8])`
的实现须将返回类型从 `AuthResult` 改为 `AuthReply`。要保留空数据响应，可返回
`AuthReply { result, data: Bytes::new() }`。`Continue` 携带挑战，`Allow` 携带最终数据，
默认实现拒绝并返回空数据。穷举匹配 `ClientError` 的代码须补齐下表中新增的五个 `Reauthentication*` 变体。

异步方法 `Client::reauthenticate(&self)` 返回 `Result<(), ClientError>`。
每次交换创建新的 `AuthSession`，仅在 `finish` 校验通过后成功返回。

| 错误 | 影响 |
| --- | --- |
| `ReauthenticationUnavailable`、`NotConnected`、`ReauthenticationInProgress` | 分别表示未使用 MQTT 5 或未配置增强认证、离线、已有交换进行中。本次调用不发包，连接状态不变。 |
| `ReauthenticationTimeout` | 超出整次交换的 10 秒期限。 |
| `ReauthenticationRejected { reason: ReasonCode }` | broker 发送了 DISCONNECT。 |
| `ReauthenticationFailed` | 回调失败或返回数据超过 65,535 字节，隐藏具体细节。 |
| `ProtocolViolation` | 收到意外 AUTH、非法原因码、畸形数据，或认证方法缺失、改变。 |

交换失败会结束连接。传输中断返回 `NotConnected`，关闭时也可能返回 `ShuttingDown`。
丢弃 future 只会取消等待。

### 用户组、外部认证器与热重载

`Identity` 新增 `groups: Vec<String>`（1.0 前结构体字段变更：完整字面量须补充该字段；
组在写入前去除空名称、排序并去重）。`Authenticator::identity_groups(&Connect, &str) -> Vec<String>`
默认返回空，在首次认证成功后调用；`UserListAuth` 从认证文件可选 `groups` 填充。重认证不
改变已捕获的组。

`BrokerSharedBuilder::listener_auth(listener_uri, Arc<dyn Authenticator>)` 注入监听器级
认证器并覆盖配置/全局认证器；`.auth`/`.acl` 注入全局策略。未知监听器键返回
`BrokerBuilderError::UnknownListener`。注入来源优先于配置文件，在
`BrokerShared::apply_reload` 后保留，并计入库级生产安全守卫。`BrokerProtocolError` 新增
`AclFileDuplicateGroup`、`AclFileInvalidGroupName`、`AuthFileInvalidGroup`、
`AuthFileInvalidUser` 与 `AuthFileDuplicateUser`；
`BrokerConfigError` 新增 `OpsTlsMaterialPair`、`OpsAuthTokenFile` 与 `Otlp*` 变体；
`BrokerError` 新增 `Ops(String)` 与 `Otlp(String)`。CLI 校验与依赖文件热重载在
`crates/mqtt-cli/src/broker.rs` 监听 TOML 以及认证/ACL/TLS 文件内容。

### 报文长度 API 与源码兼容性

`Publish::encoded_len(version)` 计算完整 PUBLISH 长度；`Properties::encoded_len(version)`
包含 MQTT 5 属性长度前缀，MQTT 3 返回零，二者均不分配内存。编解码器通过实际序列化路径提供
`encoded_packet_len(&packet, version)` 和 `fit_optional_diagnostics(packet, version, max)`；
后者只移除允许省略的可选诊断属性。

`MqttCodec::new(version, max)` 和 `with_default_limit(version)` 仍只配置接收上限。
`set_outbound_max_packet_size(max)` 设置独立的发送上限，`outbound_max_packet_size()` 读取该值，
默认 `u32::MAX`。编码超限时目标缓冲区保持不变。

`BrokerConfig.max_packet_size` 配置 broker 自身接收上限（默认 1,048,576 字节；零值在绑定
监听器前拒绝），限制初始 CONNECT／认证帧及后续全部 MQTT 报文，并在 MQTT 5 CONNACK 中声明；
它与用于 broker 出站写入的对端 CONNECT 上限保持独立。

`SessionConfig` 新增 `max_packet_size: u32`（出站，默认 `u32::MAX`）及
`protocol_version: ProtocolVersion`（默认 V5）。完整结构体字面量须补充两字段，直接使用 MQTT 3
Session 时须选择对应版本。`max_packet_size(max)` builder 和
`Session::validate_outbound(&message)` 支持在状态变更前准入校验；双端 Actor 均设置版本与对端上限。

`CodecError::PacketTooLarge` 从 `{ max }` 改为 `{ size: usize, max: u32 }`，
`SessionError` 和 `ClientError` 新增同名变体。下游穷举匹配和字段模式可能需要更新。
CLI 与 Python 沿用已有错误／异常路径提供本地化诊断，行为见[资源上限与重连](../explanation/architecture.md#_5)。

### 运维 HTTP API、管理 API 与原生 OTLP

`BrokerConfig` 新增 `ops_listen: Option<SocketAddr>`（默认 `None`；TOML `ops_listen`；
CLI `--ops-listen`）、`ops_auth_token_file`、`ops_tls_cert`、`ops_tls_key`（CLI
`--ops-auth-token-file`、`--ops-tls-cert`、`--ops-tls-key`），以及 `otlp: Option<OtlpConfig>`
（TOML `[otlp]`）。无效地址/配对、OTLP endpoint/header/CA 错误与不安全的 `--production`
配置会在 MQTT 监听器启动前失败。ops TLS/令牌材料与 OTLP 配置为启动期配置。

`mqtt_broker::serve(listener, shared, recorder)` 保留明文/无令牌兼容入口（管理 API
关闭）。`mqtt_broker::serve_with_options(listener, shared, recorder, OpsOptions)` 支持 Bearer
令牌与经 `OpsTlsConfig`（`from_paths`/`from_pem`，Debug 脱敏；`OpsOptions` Debug 隐藏令牌）
校验的 TLS。`ops` 模块仍作为同一组入口的已文档化高级路径保留。配置令牌后所有路径要求常量时间 `Authorization: Bearer`；未配置时 `/api/v1/*` 返回 403
`management_disabled`。需认证路由为 `GET/HEAD /api/v1/clients`、`DELETE
/api/v1/clients/{id}`、`GET/HEAD /api/v1/sessions`、`DELETE /api/v1/sessions/{id}`、
`GET/HEAD /api/v1/retained` 与 `DELETE /api/v1/retained?topic=...`，使用严格 `limit`/`offset`
分页与稳定 JSON 错误码。管理端通过 off-thread 读取会话并以准入租约删除离线会话；保留元数据
不返回载荷。`RetainedStore::list()` 枚举包含 `$` 主题的全部保留消息。
`mqtt_broker::load_auth_token_file` 校验令牌文件且不回显内容。`/metrics` 仍输出 Prometheus 文本，
`/healthz`/`/readyz` 保持 200/503 契约。

`mqtt_broker::PreparedOtlp::prepare(&OtlpConfig)` 校验运行时 CA/TLS 材料；
`start(shared, recorder)` 启动有界 OTLP/HTTP protobuf 指标/日志/链路导出，注册全局
`capture_layer()` tracing 捕获目标，并返回 `OtlpRuntime`，其 `shutdown()` 在有界超时内
flush。指标快照已记录的 `mqtt_*` 与实时 `$SYS` 值并保留标签；日志/span 脱敏且队列有界。
`OtlpConfig` 的 `Debug` 脱敏 header 值与 endpoint 内嵌凭据。`OtlpConfig` 与根级
OTLP 项（`PreparedOtlp`、`OtlpRuntime`、`capture_layer`、`OtlpLayer`）均由 `mqtt_broker`
再导出，`otlp` 模块仍作为已文档化高级路径保留。Rustdoc 记录成员细节。手写示例
`crates/mqtt-broker/examples/external_auth.rs` 演示注入外部认证与组 ACL。

`SnapshotRecorder::snapshot()` 的键是含排序标签的规范序列标识
（`name{label="value",...}`），仅标签不同的序列保持独立。运维端点按 Prometheus 规则转义
标签值，使用 `# TYPE` 分组 counter、gauge 与 summary 形式的直方图，并按确定性顺序输出。

### 类型化错误详情与源码兼容性

库错误通过 `thiserror` 保留类型变体和原始 `source()` 原因链。CLI 命令失败由独立的安全
`miette` 展示对象呈现，运行时事件使用结构化 `tracing`。库 `Display` 保持确定性的英文；
CLI／Python 适配层翻译已知变体并对动态展示值和原因脱敏，不改变存储的 Rust 错误。
操作系统／依赖措辞保持不透明，认证／ACL 和增强认证回调失败仍使用通用说明。

本次 1.0 之前的变更有意调整以下公开 Rust 错误载荷：

- `ClientError::Connect` 接受 `ClientConnectError`（类型化传输或 `Opaque`），
  `ClientError::Codec` 接受 `ClientCodecError`（类型化编解码／会话或 `Opaque`）。
  转换保留既有报文长度、I/O 和协议分类。
- broker 协议、存储、builder、认证文件和 ACL 文件详情使用类型化载荷；传输错误包装
  `TransportError`，后端／文件／JSON 失败保留原始来源。
- `TransportError::TlsConfig` 接受 `TlsConfigError`，`TlsMaterial` 保留依赖来源，
  不再仅携带预先格式化的字符串。

下游构造器和穷举匹配须采用这些载荷，应检查变体／来源而非匹配 `Display`。
CLI 退出码、Python 异常类、MQTT 数据／原因码、持久化语义和 `no_std` 核心支持不变。
`mqtt_i18n::sanitize_diagnostic` 是展示辅助函数，不修改原因链或应用数据。

### 已文档化的公开声明

清单独立扫描项目自有的 crate 根级公开声明与重导出，检查对应的双语说明；错误变体也有对应中文说明。
Rust 标准 `Display` 保持确定性的英文，由展示适配层提供本地化诊断。

<!-- API:RUST -->
