---
title: "架构"
lang: zh-CN
description: "依赖图、纯度边界、连接 Actor、可插拔存储、背压、可观测性与扩展点。"
tags:
  - docs
status: new
---

## 架构 :lucide-network:

> 协议类型、编解码、会话和路由各自独立，由 broker 与客户端引擎编排，传输层提供字节流。

吞吐与投递数学模型（路由无关、只在 broker 终止）：

$$
\text{fanout} = \frac{\text{delivered}}{\text{published}} \qquad
\text{expected\_delivered} = \text{published} \times \text{fanout}
$$

（`fanout` 为每条消息的目标订阅者数，`published` 为发布条数，见 [Bench 报告](../performance/report.md)的关键指标。）

### 依赖图（无环） :lucide-sitemap:

图中沿用源码组件名；Cargo package 使用 `rs-mqtt-*`，Rust library target 保留 `mqtt_proto` 等名称，CLI binary 仍为 `mqtt`，Python 模块仍为 `pyrs_mqtt`。
箭头由被依赖的 crate 指向使用方，仅列出 workspace 内的普通依赖，不含测试依赖。

```mermaid
graph LR
    proto(mqtt-proto) --> codec(mqtt-codec)
    proto --> session(mqtt-session)
    proto --> router(mqtt-router)
    proto --> broker(mqtt-broker)
    proto --> client(mqtt-client)
    proto --> cli(mqtt-cli)
    proto --> pycore(mqtt-py-core)
    proto --> pyr(mqtt-py)
    codec --> broker
    codec --> client
    session --> broker
    session --> client
    router --> broker
    transport(mqtt-transport) --> broker
    transport --> client
    transport --> cli
    transport --> pyr
    broker --> cli
    client --> cli
    client --> pyr
    pycore --> pyr
    i18n(mqtt-i18n) --> cli
    i18n --> pyr
```

### 纯度边界

| crate | 纯度 | 理由 |
|---|---|---|
| `mqtt-proto` | 纯类型 + 自校验，零 I/O、零 tokio、时间不读时钟 | 协议「体」，可被 codec/session/router 安全复用 |
| `mqtt-session` | 纯状态机，事件进/动作出，`now: Instant` 注入 | 全路径确定性测试（注入时钟） |
| `mqtt-router` | 纯匹配（Trie + 保留索引 + 共享订阅），无 channel/网络 | 匹配结果由 broker 侧执行 |
| `mqtt-codec` | 帧编解码（tokio-util Codec），零业务逻辑 | 粘包/半包/变长整数边界 |

### 工程结构与设计模式

8 个库 crate 以 crate-root 为 Facade，仅保留具有独立调用价值的服务模块公开
（`mqtt_proto::{error,packet,properties,reason,topic,validate}`、
`mqtt_broker::{ops,otlp,store,store_redb}`）。内部依赖方向遵循上方分层：`mqtt_proto`
与 `mqtt_i18n` 是基础层；`mqtt_codec`、`mqtt_session`、`mqtt_router` 与 `mqtt_transport`
只依赖 `mqtt_proto`；`mqtt_client` 组合协议、编解码、会话与传输 crate；`mqtt_broker`
再组合路由 crate；CLI 与 Python crate 是只消费库 crate 的适配层，不允许反向依赖。

大型实现模块按职责拆分，同时保持 crate 内接口与行为不变：

- `mqtt-client` 持久化拆分 Facade 与聚合类型（`persistence/mod.rs`）、独占所有权与原子
  文件替换（`persistence/file.rs`）、带版本的二进制编解码
  （`persistence/format/{encode,decode,reader}.rs`）以及带回滚的事务状态变更
  （`persistence/state/{mod,exchanges}.rs`）。
- `mqtt-broker` 配置在 `config/` 下拆分值类型、`BrokerConfig`、OTLP 设置与校验、类型化
  错误及跨字段校验；运维接口拆分 HTTP 解析／序列化与分发
  （`ops/http/{request,response}.rs`），管理接口拆分路由／查询解析与资源处理器
  （`ops/management/{query,handlers}.rs`）；OTLP 拆分捕获字段／层／转换
  （`otlp/capture/`）与指标点位／请求／信号编码（`otlp/encode/`）。
- `mqtt-py` 保持阻塞与协程适配器分离，同时将 QoS 校验、过滤器校验、命令构造与订阅成功
  回调通知提取到 `command/helpers.rs` 共享。
- `mqtt-broker` 发布批次拆分持久化计划（`store/publication.rs`）、单 redb 事务执行
  （`store_redb/publication.rs`）、接收者规划（`actor/routing/plan.rs`）与动作阶段暂存
  （`actor/actions/atomic.rs`）。

重构按单一职责与 DRY 划分内聚模块边界，按 KISS／YAGNI 不引入单实现 trait，并在自然
边界沿用 Facade、Adapter、Repository、Guard／RAII、Strategy、Builder、Decorator 与
Command 接缝。参考的 Rust 库架构规则在兼容处采纳：Facade 导出、`pub(crate)` 内部项、
最小依赖与 feature 门控、枚举表达状态、库错误使用 `thiserror`（库内禁止
`anyhow`/`eyre`）、rustdoc 与 doctest 示例、完整 manifest 元数据
（`categories`/`keywords`）、MSRV CI、模块内单元测试、既有纯逻辑核心的属性测试以及
clippy 零警告。项目既有边界优先：pre-1.0 阶段不做 Major 版本升级或不发布到 crates.io
所需的语义化版本发布门禁；保留既有 `bytes::Bytes` 等零拷贝公开 API 类型；本轮不引入
typestate 或 `prelude` 模块；`no_std` 范围保持 `mqtt_proto`/`mqtt_session`。

架构守卫可独立运行，也已接入 CI 与提交钩子：

```bash
uv run --no-project python scripts/check_architecture.py
```

它校验公开模块白名单、无环内部依赖方向、8 个库 crate 的
`#![forbid(unsafe_code)]`/`#![warn(missing_docs)]`/`readme.workspace` 规范，以及所有
workspace crate 的完整 manifest 元数据；其单元测试覆盖违规样例。

### 连接 Actor

`rs-mqtt-i18n` 为 std 专用展示组件，使用不可变上下文为 CLI／Python 格式化嵌入式语言资源。
领域错误与 `no_std` 状态机不依赖环境语言状态。

每连接一个 Actor，轮询入站报文与**有界**投递通道（默认 1024 条）；关闭及接管使用独立控制信号：

- **握手**：原始字节缓冲读首个 CONNECT 帧 → `probe_connect_version` 探测内嵌级别
  （v5 CONNECT 含 Properties 段，无法用单一 codec 先解任意版本）→ 用协商版本重建 codec。
- **Auth/ACL**：CONNECT 后经 `Authenticator`/`Acl` 钩子裁决；默认 allow-all，仅适合开发，生产需显式配置认证与授权策略。
- **首次增强认证**：可选 `begin_enhanced_auth` 工厂为 admission 创建独占的
  `EnhancedAuthSession`；握手驱动负责 MQTT 方法／方向／顺序校验及 `AuthReply` 挑战／最终
  数据传输，在身份检查、lease、连接接管和 Session 恢复前完成。整个 admission 共用一次
  `connect_timeout` 并可由停机取消；无交换对象时沿用原 `authenticate` 行为。
  ACL 主体仍来自 CONNECT 用户名。
- **客户端认证**：`EnhancedAuth` 为每次尝试创建新的 `AuthSession`。
  `initial_data`／`respond`／`finish` 负责算法，握手负责报文校验与一次 10 秒
  CONNECT／AUTH／CONNACK 期限；最终校验先于投递 Session 协调、`Connected` 和重放。
  取消或失败释放算法状态，并保留上一次投递 Session。
- **重认证**：连接 Actor 保存本次 CONNECT 的认证方法和就绪／等待应答阶段；成功 CONNACK
  回显原认证方法。先校验 AUTH 的方法、
  方向和顺序，再调用 `auth_challenge`；响应携带原认证方法，`AuthReply.data` 提供下一轮挑战
  或最终证明，拒绝时丢弃数据。Rust 与 Python 共用客户端引擎，每次交换创建新的 `AuthSession`，
  各轮共用 10 秒期限。取消等待后交换继续。Python 工厂和回调在引擎线程同步执行，
  禁止重入同一客户端。重认证期间普通报文
  继续流转；认证方法和阶段不写入 Session，重连时重新建立。
- **会话接管**：同 client_id 新连接使旧连接以 v5 Reason 0x8E（Session Taken Over）关闭，
  并等待其存储与 Will 清理结束；注册表在清理完成后才移除旧实例。
- **出站**：持久订阅者的 QoS 1／2 投递在发布方收到确认前进入有界消息存储队列，在线时同样执行；
  通道仅唤醒重放，原子提升将所有权交接给出站交换。其他投递使用有界投递队列。溢出策略为
  {drop_new, drop_old, **disconnect（默认）**}，在线投递队列与存储队列的 drop_old 均淘汰最旧消息；
  单条超限消息仍被拒绝。
- **慢消费者**：队列满按策略断开并计数 `slow_consumer_disconnects`。

### 存储 trait（可插拔）

`SessionStore` / `MessageStore` / `RetainedStore` 默认使用内存实现；可选 `redb-store` feature
启用基于 `redb` 的持久化。

**持久化阶段契约**：使用内置 redb 存储集且句柄未被替换时，一个动作阶段的保留消息更新、
持久／离线接收者队列写入及入站／出站交换记录在同一事务中提交，之后才发送依赖的协议输出。
QoS1 的入站日志与清除在该事务内提交后才发送 PUBACK；QoS2 先落盘后 PUBREC，投递、保留更新、
接收者队列与入站清理一起提交后才发送 PUBCOMP。单个接收者队列配额拒绝只丢弃该接收者；
必需保留配额拒绝回滚整个阶段，Will 仅跳过保留写入。内存存储与自定义或已替换句柄保持逐调用顺序语义。

**内置 redb 设计**：存储工作保持增量且受界：

- retained 配额使用事务内条目／计费字节元数据，旧数据在打开或首次写入时惰性回填，直接写保留表会使
  元数据失效；`matching`/`list` 仍校验全部记录，借用记录视图只为返回消息复制 payload 字节。
- 每条离线消息单独成行，并在每个 client 的元数据中维护下一序号、条目数与计费字节数；入队、提升与
  清理只改动相关条目，旧单 blob 队列在写入或清理时惰性迁移。
- 重放、过期清理与 retained 订阅投递按有界批次处理（最多 64 条消息／条目／client 或当前发送窗口），
  并在写事务内重新检查候选，保留并发替换与队列更新。多过滤器 SUBSCRIBE 在 retained 投递前只快照一次
  路由集合；批量交换清理在单个事务中删除指定出站记录或某 client 的全部入站／出站记录；无变更时不提交。
- 借用切片值包装器保持旧 `Vec<u8>` 表类型名与磁盘编码，既有数据库仍可读取，读取时原地解码。

两个共享状态工厂复用同一 Auth/ACL 与 RoundRobin 路由装配路径。`default_shared` 始终使用内存，
仅 `shared_with_backend` 按 `store_backend` 选择存储。Builder 对每个存储执行一次观测包装，
并恢复一次会话；存储和安全配置错误均在绑定监听器前返回。

自定义 `MessageStore` 必须显式实现 `put_outbound_state` 与 `list_outbound_state`，完整保留
`StoredOutbound` 的 `publish`、`phase`、`sequence` 字段；这两个方法不再提供默认实现。
仅处理 PUBLISH 的 `put_outbound`、`list_outbound` 仍可使用，但无法保留等待 PUBCOMP 的
QoS 2 交换阶段或原始发送顺序。已有自定义后端需要补上两个状态方法；内置内存和 redb
后端已实现它们。redb 继续按原有兼容规则读取旧 PUBLISH-only 记录。

### 背压与资源上限

broker 接收上限为 `BrokerConfig.max_packet_size`（默认 1 MiB = 1,048,576 字节；TOML
`max_packet_size`；CLI `--max-packet-size`），对每个接收报文（包括初始 CONNECT 与增强认证
帧）执行，并在 MQTT 5 CONNACK 中声明；0 值在绑定监听器前的配置校验中拒绝。客户端接收上限
使用 `ClientConfig.max_packet_size`，全部协议版本均由接收编解码器执行，MQTT 5 另在 CONNECT
中声明；零值在连接传输前拒绝。双向上限独立：CONNECT 限制 broker 发送，CONNACK 限制客户端
发送。对端省略 Maximum Packet Size 时使用 `u32::MAX`，仍受 MQTT Remaining Length 协议上限
约束；零值非法。

长度包含完整控制报文的固定头、Remaining Length 前缀、主题、包编号、属性及载荷，等于上限时允许发送。
MQTT 5 Message Expiry 从接收入口开始计时并包含排队耗时：保留存储、离线队列与有界在线投递队列
都携带绝对期限；已过期条目不投递，在线出队消息将属性递减为剩余整秒数。过期值为 0 表示立即过期，
而非永不过期。
Session 在占用编号、配额、字节预算或别名前校验 PUBLISH，编解码器在追加任何输出前检查最终编码帧。
自动 Topic Alias 的额外字节导致超限时省略该元数据。在线新建的 PUBLISH、SUBSCRIBE、UNSUBSCRIBE
超限时在本地返回 `ClientError::PacketTooLarge { size, max }`，连接继续可用。

客户端已接受的消息在重连上限变小时保留顺序、编号和有界存储；受阻 PUBLISH 阻止后续发布越过，
可容纳的独立 PUBREL 仍可完成。消息可能等待至兼容连接出现或应用关闭，不新增取消或本地丢弃接口。

broker 按接收方丢弃超限实时及 retained 投递，保留 retained 存储和其他接收方。已连接接收方的长度检查
先于队列准入，超限投递不会触发慢消费者断连，也不会在 DropOld 下淘汰可容纳的排队消息。
实时 `$SYS` 更新也在进入在线队列前执行相同的接收方长度检查。离线队首必须先原子丢弃
再推进，恢复的超限 PUBLISH 必须先清除持久记录再重放；等待 PUBCOMP 的交换保留 PUBREL。
清理存储失败时关闭该连接，后续消息不能越过。共享订阅保持既有接收方选择，不因超限选择替代者。

诊断控制报文可删除可选 Reason String 和 User Property 以满足上限，保留原因码、确认条目及认证方法／数据。
必要内容仍无法容纳时关闭连接，PUBLISH 内容不会裁剪。接收超限帧时尝试发送可容纳的 MQTT 5
`DISCONNECT(PacketTooLarge)` 后关闭；该响应也超限时静默关闭。MQTT 3 保持直接关闭的行为。
无属性的正常 MQTT 5 DISCONNECT 使用两字节形式，对端上限为二字节时仍能优雅关闭并抑制客户端遗嘱。

其他默认值：topic 层级 ≤64；
每会话订阅 ≤1024；本端 Receive Maximum 64；出站队列 1024；离线队列 10000 条 / 64MiB；
每个 Session 额外限制为 10,000 条出站 QoS 交换及 64MiB，完成前持续记账，与投递通道及
Receive Maximum 分开。投递通道另有 64MiB 字节预算，均计入主题和动态属性值，排除分配器
开销及预留容量。
可配项（`BrokerConfig`）：`max_clients`、`max_pending_connections`、`outbound_queue`、
`max_outbound_entries`、`outbound_queue_max_bytes`、`offline_queue_max_entries/bytes`、
`overflow_policy`、`connect_timeout`、`receive_maximum`、`topic_alias_max`、`max_subscriptions`、
`expiry_sweep_interval`、`retained_max_entries/bytes`（保留消息预算，0 = 不限）、
`will_outbox_max_entries/bytes`、工作线程与发布限速字段，以及认证、TLS 与存储配置。
完整字段列表及默认值见[配置文件](../guides/configuration.md)。

最多 128 个传输／MQTT 握手共享从 TCP 接入到准入完成的十秒预算；活跃额度在认证后获取，
满额时允许合法接管替换旧连接。关闭 listener 后停止准入并等待其所有连接任务结束。
每连接预算随 `max_clients` 倍增，离线会话另有预算及过期时间；这些限制不等于全局进程 RSS 上限。

### 客户端引擎

引擎私有模块分别承载公共句柄、命令暂存、CONNECT 协商、在线连接循环、动作执行与重连退避。
`mqtt_client::Client` 仍为公共入口；Session 持有协议状态，引擎负责 I/O 和调度。

`Client::connect(config)` 在调用方的 Tokio 运行时中启动驱动任务，并返回客户端句柄与事件接收端。
返回时不保证网络握手已完成，应用通过 `ClientEvent::Connected` 确认连接成功。
驱动提供自动重连（指数退避 + 抖动，上限可配）、有界离线缓存和事件流
（`Message` / `Connected` / `Disconnected` / `Published`）。重连后 inflight 以 DUP=1 重放。
ClientConfig 在线预算默认为 10,000 条未完成 QoS 发布及 64MiB，超限在接收前返回错误；
离线重放等待 Session 容量后再交接所有权。命令暂存最多 256 条，独立使用
`outbound_queue_max_bytes` 字节预算；初始握手期间同样计费，超额在入队前返回 `OutboundQueueFull`。
`EventReceiver` 替代原 Tokio 接收器，提供 `recv`、`try_recv`、`close`、`len`、`is_empty` 和 `is_closed`。
事件队列最多 256 条／64MiB，消息及发布完成事件在取出或丢弃前持续占用额度。
队列满时，驱动等待可用空间，可能推迟入站 QoS 1 的 PUBACK 和下一次套接字读取。
应用等待依赖入站报文的命令完成时，应并发消费事件。
单条事件超过全部预算时停止驱动。取出后由应用持有的事件不计入该队列预算。
关闭或丢弃接收器表示放弃后续事件，客户端仍可使用。
同一 Session 的出站 PUBLISH、SUBSCRIBE、UNSUBSCRIBE 共享非零 Packet ID 占用域；
入站方向独立。SUBACK／UNSUBACK 仅释放对应种类的控制请求，等待者取消或超时不会
提前释放线上请求的 ID。标识符耗尽时拒绝新控制请求，已接受发布保持排队，控制 ACK
释放标识符后继续发送。重建连接清理控制请求，未完成发布仍按会话恢复规则保留。
订阅和退订分别等待匹配的成功 SUBACK 与 UNSUBACK，确认等待最多十秒；拒绝、原因条目数
不符、超时或断连均返回错误。MQTT 5 的 No Subscription Existed 同样视为退订成功，
MQTT 3 UNSUBACK 不含原因条目。
已建立连接的发送统一在成功后更新出站活动时间；退订写入或 flush 失败返回原始传输错误，
并结束当前连接以进入既有重连流程。
显式关闭绕过命令队列，为全部支持的协议版本
发送 DISCONNECT 并等待驱动退出。Python 绑定在独立后台线程中持有 Tokio 运行时，详见
[Python 等待与回调上限](../api/python.md#_1)。

Python 两种外观各自组合 `ConnectionOptions`，由同一映射将协议、认证、Will、MQTT 5 能力、
重连延迟及 TLS 设置应用到 `ClientConfig`。同步外观独立持有 URI、client ID 和 keep alive。
其只读能力属性在未指定时仍返回 `None`，仅在连接时应用引擎默认值。

MQTT 5 CONNACK 的 Server Keep Alive 覆盖请求的心跳周期，零表示禁用。Topic Alias 上限
按方向独立协商：CONNECT 限制 broker 向客户端发送的别名，CONNACK 限制反方向，省略即为零。
`SessionConfig.topic_alias_max` 使用对端声明的接收上限限制本端出站别名，
`inbound_topic_alias_max` 表示本端接收上限。
入站别名在应用投递或存储前解析并移除，双向映射在重连时清空。

`mqtt_proto::ServerCapabilities` 统一描述 CONNACK 的 Maximum QoS、Retain Available、
Wildcard Subscription Available、Subscription Identifier Available 和 Shared Subscription Available。
每次连接替换 Session 中的快照；属性省略时恢复 QoS 2 和功能可用的默认值。
新建请求使用不可用功能时，在分配报文或控制包编号前返回 `ClientError::UnsupportedByServer`，
连接继续可用。Maximum QoS 仅限制 PUBLISH，UNSUBSCRIBE 始终可用；
MQTT 5 订阅标识符经值域校验后写入 SUBSCRIBE 属性。

重连降低发布能力时，已接收的 QoS 1／2 消息保持原语义、顺序、字节记账和未完成包编号。
不兼容 PUBLISH 等待后续兼容连接再发送，包含有界离线队列和 Session 队列中的消息。
队首受阻时后续排队消息不能越过，容量可能持续占用；此等待不会触发重连或成功完成事件。
已经等待 PUBCOMP 的 QoS 2 交换仍可发送 PUBREL 并完成。

URI 凭据按百分号编码解码为 UTF-8，`+` 保持原字符；非 UTF-8 值拒绝。
`ClientConfig.username` 或 `password` 任一显式设置时，整对显式凭据覆盖 URI 凭据。
WS/WSS 请求保留编码后的路径和查询串（含参数顺序），HTTP URL 不携带 userinfo。
TCP、TLS 与 WebSocket URI 接受带方括号的 IPv6 字面量；`mqtts://` 直连 TLS 在构造
rustls 服务器名前去除方括号，`socket_addr()` 也会为未加方括号的 IPv6 主机补上方括号。

传输层内部按客户端连接、监听绑定、TLS 材料、WebSocket 协商和字节流适配拆分，
公共类型与函数仍由 `mqtt_transport` 导出。WebSocket 服务端从子协议列表中选择 `mqtt`，
支持重复头字段，未提供时返回 HTTP 400；客户端要求服务端选择 `mqtt`。
读取跳过空二进制帧、拒绝文本消息，空读取缓冲立即完成；写入仅在底层发送端就绪后接收字节。

### 可观测性

tracing 创建每连接 `mqtt.connection` span（`client_id`、`remote`）与 `ops.request` span
（`method`、`path`）；日志卫生：默认不记载荷与凭据。Broker 指标均以 `mqtt_` 为前缀：

- `mqtt_publish_recv_total{qos}` 在发布 ACL 接受应用消息后计数，包含 Will；QoS 2 在
  PUBREL 时到达此边界，重复协议包不重复计数。接收不承诺每个订阅者均已收到。
- `mqtt_publish_enqueued_total`、`mqtt_offline_enqueued_total` 分别计成功进入数据投递
  channel 和消息存储队列的次数；后者包含持久订阅者在线 QoS 1／2 投递，唤醒标记不计数。
- `mqtt_publish_sent_total{qos}` 仅在 PUBLISH 成功完成传输写出及 flush 后计数，包含
  retained、离线、系统主题及重连投递；不代表对端已收到。`mqtt_publish_acknowledged_total`
  对每次成功完成的 QoS 1／2 交换仅计一次，`mqtt_publish_rejected_total` 计对端拒绝。
  QoS 0 不计确认。
- `mqtt_packet_too_large_dropped_total` 计按接收方发生的本地报文超限丢弃；持久化条目在清理成功后计数，
  不计入成功发送、确认或对端拒绝。
- `mqtt_bytes_total{direction}` 使用 `received`／`sent`，在接收／写出边界计载荷字节，
  不含 MQTT 头部或传输帧。`$SYS` 的接收／发送消息及字节计数使用相同边界。
- `mqtt_dropped_outbound_total` 计数据通道准入拒绝，`mqtt_offline_dropped_total` 计存储队列
  新消息拒绝，包含持久在线投递。`mqtt_outbound_evicted_total` 计在线队列在 `drop_old` 下
  淘汰最旧条目的次数。存储接口返回错误时，`mqtt_store_errors_total{store,operation}` 每次接口调用计一次；
  内置 redb 发布批次失败在批次边界以 `operation="publication_batch"` 计一次。
  拒绝与存储失败均不计为成功写出或确认。
- `mqtt_queue_depth`／`mqtt_queue_bytes` 计在线 channel 持有的条数／数据字节；
  `mqtt_session_queue_depth`／`mqtt_session_buffered_bytes` 计活跃 Session 等待条数／
  持有的出站数据字节；`mqtt_inflight` 计活跃入站及出站 QoS 交换。
  出队、丢弃和连接退出均释放相应 gauge 记账。
- `mqtt_active_connections` 反映连接注册表；`mqtt_persistent_sessions` 是最近一次成功
  枚举存储的记录数快照，在启动及过期 sweep 时刷新，已过期但未删除的记录仍计入。
  `mqtt_route_match_duration_seconds` 记录直方图样本，`mqtt_slow_consumer_disconnects`
  按连接统计首次溢出断开请求，`mqtt_protocol_errors_total` 计畸形帧及状态机协议错误关闭。
  调试级别（`mqtt broker -v`）记录该请求的 `client_id`、`unix_ms`、`reason_code`（151，超出配额）
  和 `refusal`（`full`、`byte_limit` 或 `offline_queue`）。`depth` 和 `capacity` 采自记录时的在线通道，
  并发出队可能改变深度。
  `mqtt_outbound_refusals_total` 按 `reason` 区分槽位满 `full`、字节额度不足 `byte_limit` 及通道关闭 `closed`。

指标假定每个 recorder 只有一个 broker。存储快照可能滞后一个 sweep 周期，活跃 gauge
不包含已断开连接的持久交换。离线淘汰／过期有独立存储行为，不能由在线拒绝计数推导。

可选运维端点通过 `BrokerConfig.ops_listen`（TOML `ops_listen`）或 `--ops-listen <ADDR>`
配置，默认关闭。`mqtt_broker::ops::serve` 保留兼容的明文/无令牌入口（管理 API 关闭）；
`ops::serve_with_options` 接受 `OpsOptions` 以配置 Bearer 令牌与/或已校验 HTTPS 材料
（`OpsTlsConfig`，Debug 脱敏）。服务为有界 HTTP/1.1（8 KiB 请求头、5 秒连接/TLS 握手期限、
最多 64 并发）。配置令牌后所有路径要求 `Authorization: Bearer <token>`，使用常量时间比较，
失败返回 JSON `401` 与 `WWW-Authenticate: Bearer`；未配置令牌时 `/api/v1/*` 返回 JSON `403
management_disabled`。令牌与 Authorization 值不会写入日志。

未启用鉴权时，`GET/HEAD /metrics` 返回 Prometheus 文本
（`text/plain; version=0.0.4; charset=utf-8`），已记录的 `mqtt_*` 序列按 `# TYPE` 分组
（counter、gauge，直方图以带 `_count`／`_sum` 的 summary 输出），并附带 `$SYS` 样本：
`mqtt_sys_connections`、`mqtt_sys_messages_received_total`、
`mqtt_sys_messages_sent_total`、`mqtt_sys_bytes_received_total` 与
`mqtt_sys_bytes_sent_total`。`GET/HEAD /healthz` 返回 200 `ok`；`/readyz` 运行中返回 200，
`BrokerShared::request_shutdown()` 后返回 503。基线未知路径 404、非法方法 405 并带 `Allow`、
畸形请求 400，响应带 `Content-Length` 与 `Connection: close`。

需认证的 `/api/v1` 路由返回 JSON 包装与严格 `limit`（1..=1000，默认 100）/`offset` 分页：
`/clients` 按 `client_id` 列出在线连接，`DELETE /clients/{id}` 发送 MQTT 5 `0x98
AdministrativeAction`；`/sessions` 通过 off-thread 存储读取枚举持久会话，`DELETE /sessions/{id}`
仅在准入租约下删除离线会话（在线返回 `409 session_online`），清理会话记录、离线队列、交换
与路由；`/retained` 只列出无载荷元数据，`DELETE /retained?topic=...` 删除指定保留主题并释放
配额。错误使用稳定 JSON 错误码（400/401/403/404/405/409/500）。

原生 OTLP 导出通过 `BrokerConfig.otlp`（`[otlp]`，默认关闭）配置：
`mqtt_broker::otlp::PreparedOtlp` 在绑定监听器前校验 HTTPS CA 与连接配置；`start` 启动后台
导出循环、注册全局 tracing 捕获层（`capture_layer`）并返回有界关闭时 flush 队列的
`OtlpRuntime`。循环快照 `SnapshotRecorder` 与实时 `$SYS` 计数，向 `<endpoint>/v1/metrics`、
`/v1/logs`、`/v1/traces` POST OTLP protobuf（`application/x-protobuf`），支持配置 header 与
超时。指标保留标签与累计计数；日志映射脱敏 tracing 事件；链路导出连接与运维 span。导出队列
有界（各 2048 条），失败记录不含凭据的告警并在下一周期重试，不阻塞 MQTT 或健康端点。启用
OTLP 指标无需 `--metrics`/`--ops-listen` 即安装记录器；`[otlp]` 与运维配置为启动期配置。

### 边界与扩展点

- 集群/跨节点路由、规则引擎：`Router` 的 `Recipient` 抽象 + 存储 trait。
- QUIC：保留在 `transport` 的扩展边界，当前未实现。
- WS/WSS 服务端监听：`transport` 已实现 `Listener` 与 MQTT 子协议校验；认证仍由 broker 配置决定。
- 认证档案：`Authenticator`/`Acl` trait；认证文件可附 `groups`，自定义认证器可通过
  `identity_groups` 返回组，ACL 文件定义合并的主体/组规则并保持拒绝优先与 fail-closed。
  `BrokerSharedBuilder` 支持全局 `.auth`/`.acl` 与监听器级 `.listener_auth` 注入，注入来源在
  `apply_reload` 后保留；未知监听器键使 build 失败。安全守卫识别注入来源并要求显式认证加
  TLS 或回环监听。默认监听为回环（`mqtt://127.0.0.1:1883`），库入口
  `accept_loop`／`accept_loop_tls` 对非 production-safe 配置返回 `BrokerError::UnsafeListener`，
  除非置 `BrokerConfig.allow_insecure_listener`（仅限本地开发）。
- 安全热重载：`BrokerShared::apply_reload` 原子校验并准备全局/监听器认证、ACL 与 TLS 材料；
  CLI 监听 TOML 与依赖文件内容，任何失败均完整保留上一策略/acceptor；监听绑定及其他启动期
  配置（上限、协议能力、存储、工作线程、限速、运维、OTLP）变更会被拒绝；已有连接保留捕获策略。
- 原生 OTLP/HTTP：`otlp::capture_layer()` 接入进程全局运行时，`PreparedOtlp`/`OtlpRuntime`
  负责有界导出与关闭。
- 管理 HTTP：`ops::serve_with_options` 通过 `OpsOptions`/`OpsTlsConfig` 暴露 JSON 管理路由；
  `RetainedStore::list()` 枚举含 `$` 主题的保留元数据。
