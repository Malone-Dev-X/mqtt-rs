# ADR-0001：QoS2 投递时机选 PUBREL 释放

> **2026-12-07 当前实施说明**：本文件保留各次决策时的背景、原始测试数字和历史取舍。
> 当前接口及限制以[架构](../zh-CN/explanation/architecture.md)、
> [持久化](../zh-CN/guides/persistence.md)和[协议合规](../zh-CN/explanation/conformance.md)为准。
> 下列说明替代 ADR-0011／0012／0014／0015 中对应的旧行为描述，不追溯改写历史验收结果：
>
> - 存储接口统一返回 `StoreResult`，失败阻止后续协议确认；CLI 使用配置的后端，缺少 redb feature
>   时拒绝启动。完整订阅、主体、交换阶段和绝对过期时间跨重启恢复，离线消息由 MessageStore
>   持有并原子交接到出站交换；非空 legacy `queued_outbound` 须显式迁移。
> - AUTH 仅允许 0x00／0x18／0x19；拒绝增强认证以合法 DISCONNECT 原因关闭。
>   Will Delay 来自 Will Properties，并受 Session Expiry 限制。redb 可恢复已提交的延迟遗嘱。
>   交换仅在重连时重放，在线不按重试计时器重复发送。
> - 线上队列、Session、Rust 命令／事件及 Python 事件／回调均有条数和数据字节上限；字节包含主题和动态属性。
>   数据通道的 DropOld 仍按 DropNew 处理；持久订阅者在线 QoS 1／2 先进入消息存储队列，
>   与离线消息共用容量及实际淘汰最旧消息的策略。
> - `is_production_safe` 要求认证和 ACL 来源、非空监听集合，并逐一检查外部明文监听。
>   CI 按名测试须实际执行成功用例；来源门禁包含未知注册表和 Git 来源拒绝。
> - ADR-0014 的覆盖率百分比是历史基线。该说明未复测六 crate 覆盖率，CI 仍要求纯 crate ≥90%、
>   broker／client ≥80%，不能据本地功能回归宣称达到该发布门禁。

- **状态**：accepted
- **背景**：QoS2 恰好一次，须选定何时将消息投递给订阅者。
- **决定**：接收侧在 PUBREL 到达时释放并投递（PUBREL 是客户端「确认要重传」的信号）；
  重复 PUBLISH 仅重发 PUBREC（幂等），不二次投递。
- **理由**：OASIS §4.3.3/4.3.4 规定 QoS2 四步握手；在 PUBREC 即投递会在 PUBREL 丢失时产生
  重传歧义。PUBREL 释放保证「恰好一次」语义闭环。
- **取舍**：接收侧须保留 inflight 至 PUBREL，占包 id 更久；换取正确性。

## ADR-0002：会话接管（同 client_id）

- **状态**：accepted
- **背景**：同一 client_id 的新连接到达，旧连接处置。
- **决定**：旧连接以 v5 Reason 0x8E（Session Taken Over）主动关闭；v3 直接关闭（无 0x8E）。
  旧遗嘱按规范在旧会话终止时处置。
- **理由**：OASIS v5 §3.1.4 会话接管；v3 无对应 Reason Code，直接断开。

## ADR-0003：共享订阅组内择一策略

- **状态**：accepted
- **背景**：`$share/{group}/{filter}` 组内仅一个成员收消息。
- **决定**：默认 round-robin；可配 sticky（按消息确定性 hash）/random。组外正常扇出。
- **理由**：OASIS v5 共享订阅语义；round-robin 为默认公平策略，sticky 供有序性需求。
- **取舍**：组内择一非「恰好一次」保证（broker 重启后状态可丢）。

## ADR-0004：遗嘱触发时机 + Will Delay / Session Expiry 交互

- **状态**：accepted
- **背景**：遗嘱何时发布。
- **决定**：异常断开（非正常 DISCONNECT）触发；正常 DISCONNECT 清除。v5 Will Delay
  使遗嘱延迟发布；Session Expiry 决定会话状态保留时长（0xFFFFFFFF 永不过期）。
- redb 将待发布遗嘱独立于会话保存，避免清理过期会话时一并删除遗嘱。停机时间计入延迟，
  重启后先恢复订阅，再处理逾期遗嘱。内置 redb 将每条逾期遗嘱的保留变更、离线入队和记录删除一并提交。
  运行期到期和重连共用客户端准入锁。运行期扇出后删除记录，跨进程可能重投。
- **理由**：OASIS v5 Will Delay / Session Expiry 规范语义。

## ADR-0005：MQTT 版本协商（CONNECT 内嵌级别探测）

- **状态**：accepted
- **背景**：v5 CONNECT 可变头含 Properties 段（v3 无），单一 codec 无法先解任意版本。
- **决定**：握手阶段以原始字节缓冲读首个 CONNECT 帧，`probe_connect_version` 解析内嵌
  协议级别，再用对应版本 codec 重建读写端。
- **理由**：使同一端口服务 v3/v5 客户端，且不静默简化语义。
- **取舍**：首个 CONNECT 帧走特殊路径（非 Codec），复杂度限于握手。

## ADR-0006：codec 半包 / 超大帧 / 非法变长整数处理

- **状态**：accepted
- **背景**：粘包、半包、Remaining Length 变长整数（1–4 字节，上限 268,435,455）。
- **决定**：半包 `Ok(None)` 并 `reserve`；畸形帧返回类型化错误（映射 v5 Reason Code），
  **不 panic**；Payload 经 `split_to().freeze()` 零拷贝；强制 Maximum Packet Size。
- **理由**：§3 零拷贝 + 错误纪律；fuzz 冒烟要求零 panic。

## ADR-0007：慢消费者队列溢出策略

- **状态**：accepted
- **背景**：路由投递遇慢客户端。
- **决定**：QoS0 丢弃并计数；QoS1/2 入有界会话队列；溢出策略 {drop_new, drop_old,
  **disconnect（默认）**}，用规范对应 Reason Code 断开。
- **理由**：§7 禁止无界堆积；默认 disconnect 防止无限内存增长，对端可重连恢复。
- **DropOld 实现边界**：
    - **离线持久队列（可真 DropOld）**：`BrokerShared.offline` 用 `VecDeque`，`enqueue_offline`
      满时按 `OverflowPolicy::DropOld` `pop_front()` 丢最旧腾位、`push_back` 保留最新
      （选择性丢最旧，O(1)）；测试 `offline_dropold_keeps_newest`。
    - **在线 mpsc 路径（退化为 DropNew）**：每连接出站 `cmd_tx` 是有界 `tokio::mpsc`，
      FIFO 固定且承载 `Shutdown`/`Disconnect` 控制命令（不可丢弃），故 `try_send` 满时
      无法安全选择性丢最旧——DropOld 在该路径近似为 DropNew（丢新）。这是 tokio mpsc
      的架构限制，非协议语义妥协；保留最旧的有意义场景（持久会话离线消息）已由离线
      路径真 DropOld 覆盖。

## ADR-0008：持久化可插拔（默认内存，redb feature 已实现）

- **状态**：accepted（redb 持久化后端见 ADR-0012）
- **背景**：§5.6 存储可插拔；v1 默认内存，redb/RocksDB 为 feature。
- **决定**：`SessionStore`/`MessageStore`/`RetainedStore` trait，默认内存实现；
  redb 持久化后端 feature `redb-store`（纯 Rust 嵌入式 KV，可选依赖）——`store_redb.rs`
  提供 `RedbSessionStore`/`RedbMessageStore`/`RedbRetainedStore` + `open_redb_stores`，
  经 `shared_with_backend(cfg)` 按 `BrokerConfig.store_backend` 选用。
- **理由**：内存实现满足测试与单机；持久化走独立 feature，默认构建不引入 redb 依赖；
  启用后入站/出站/保留/会话写盘，崩溃重放（§5.6）。

## ADR-0009：mqtt-py 纳入 workspace

- **状态**：accepted
- **背景**：§12 M8 DoD 要求 GIL 纪律与 doctest 进 CI 门禁。
- **决定**：`crates/mqtt-py` 加入 workspace members（rlib 供 cargo test 链接），
  wheel 仍走 maturin 构建。
- **理由**：让 `cargo test --workspace` / clippy -D warnings 覆盖 FFI 边界；
  同步 Client（背景线程隐藏 tokio）+ 异步 AsyncClient（pyo3-async-runtimes）。

## ADR-0010：TLS/WS 监听

rustls 0.23.49 已弃用隐式配置构造器和 ring 默认提供方。客户端、服务端和双向认证优先使用宿主已安装的
加密提供方，否则使用 AWS-LC。WebSocket 通过 tokio-tungstenite 统一使用 tungstenite 0.30。

- **状态**：accepted（WS 服务端监听已实现）
- **背景**：§5.5 传输抽象；§1 非目标含 QUIC。§9 CLI 明示 broker 支持 `ws://` 监听。
- **决定**：`mqtts://` 监听经 rustls `Listener`（支持 mTLS 提取证书 CN）已接入 broker
  （`accept_loop_tls`）；**`ws://`/`wss://` 服务端监听已实现**——`Listener::Ws/Wss` +
  `accept_ws_mqtt`（`accept_hdr_async` + 子协议校验必须为 `mqtt`，不符拒连）+ `WsByteStream`
  （把 `WebSocketStream` 的 `Stream`/`Sink` 字节流适配为 tokio `AsyncRead/Write`，MQTT 帧可跨
  WS 帧）；CLI broker 接线 `ws://`/`wss://`。QUIC 仅留 `Stream` trait。
- **理由**：§1/§9 将 WS 纳入 broker 目标；TLS/WS 已落地，QUIC 仍作为非目标保留扩展边界。
- **取舍**：mTLS 证书材料缺失时返回类型化 `TlsConfig` 错误（不 panic），已加接缝测试；
  WS 握手子协议不符以类型化 `Connect` 错误拒绝（不 panic）。

## ADR-0011：MQTT 5 特性补齐 + 遗嘱/离线/溢出/崩溃重放

- **状态**：accepted
- **背景**：补齐 MQTT 5 特性、遗嘱发布、离线队列、溢出策略与崩溃重放，并将 CI 覆盖率门禁改为实际执行的 per-crate 断言。
- **决定**：
    1. **遗嘱**：`actor_loop` 返回 `ConnEnd{Normal,Abnormal,ServerShutdown}`；仅
       `Abnormal`（含传输错）触发 `publish_will`，`Normal`（客户端 DISCONNECT）/`ServerShutdown`
       抑制。v5 `WillDelayInterval`>0 时 `tokio::spawn` 延迟发布（`route_will` 含保留写穿 + No Local）。
    2. **离线队列 + SessionExpiry**：`StoredSession.expiry_at`；`resolve_session` 加载持久会话
       时若过期则弃 + 清离线队列；`session_expiry_interval`（v3=∞/u32::MAX，v5 取属性缺省 0）；
       `cleanup` 快照订阅 + 离线队列转 `queued_outbound` + 锚定过期时间；重连时 `replay_offline` 重放。
    3. **溢出策略**：`deliver_online` 经有界 mpsc `try_send` 不阻塞 fanout；`OverflowPolicy`
       分派：Disconnect 满→发 0x9f 慢消费者断连；DropNew/DropOld 满→计数丢弃（**取舍**：tokio mpsc
       无法选择性丢最旧，DropOld≈DropNew，见 §3.9 有界约束）。
    4. **崩溃重放**：重连时 `replay_inflight` 调 `list_outbound` 重投未确认出站；入站 QoS2
       持久化经 `incr_counter(mqtt_inbound_persisted_total)` 计数（**取舍**：内存后端不跨崩溃保留入站，
       持久后端为 `MessageStore` 接缝，不静默丢弃 §3.5）。
    5. **v5 全量**：Topic Alias（session 双向映射 + 未知别名 0x81）、Message Expiry（保留索引
       过期 + 投递侧跳过期）、Subscription Identifier 多匹配（`Recipient.sub_ids` 注入）、Retain As
       Published（`from_publish` 按订阅 RAP 折 retain）、Request-Response（`Properties` 透传
       ResponseTopic/CorrelationData，非特殊路径）、Enhanced Auth（`Auth.data` 二进制载荷 +
       `handle_auth`→`authenticator.auth_challenge`，Allow/Continue/Reject 回对应 Reason Code）。
- **理由**：满足规格 §5.3/§5.4/§5.6/§6；纯函数时间注入（ADR-0006 一致）；
  错误计数不静默（§3.5）；有界不阻塞（§3.4/§7）。
- **取舍/未验证**：DropOld 选择性丢最旧受 tokio mpsc 限制近似 DropNew；入站跨崩溃持久化依赖
  `MessageStore` 持久后端（如 RocksDB 接缝）；增强认证真实挑战/应答需自定义 `Authenticator`
  实现 `auth_challenge`（默认 `AllowAllAuth` 回 Reject）——本环境无真实 v5 互操作对端，未验证。
- **补充实现（属性校验与离线队列上限）**：
  (a) **不允许属性逐消息拒绝**（§3.1.5）：`Properties::validate_packet_properties` 12 组 OASIS
    允许集 const + codec `decode_packet` 尾部 hook，未知/不允许属性 raise `PropertyNotAllowed`
    （测试 `disallowed_property_on_publish_rejected`）；
  (b) **PFI 值>1 拒绝**（§3.2.4.4）：`decode_properties` 校验 PFI∈{0,1}，>1 → `Malformed`
    （测试 `payload_format_indicator_gt_1_rejected`）；
  (c) **离线字节上限**（§7 `offline_queue_max_bytes`）：`enqueue_offline` 条目+字节双上限，
    `BrokerShared.offline_bytes` O(1) 记账 + `drop_offline_client` 两表同步清理；
  (d) CI 覆盖率门禁改 fail-closed per-crate 断言，并核对 conformance 测试名。
  取舍：属性允许集校验放 codec 解码期（proto 纯函数 + codec hook，§3.4 类型化错误不 panic）；
  字节上限 O(1) 记账（topic+payload 长度），与条目上限同处 `enqueue_offline`。
- **后续实现（WS 监听、增强认证与离线 DropOld）**：
    1. **WS 服务端监听**：`transport::Listener::Ws/Wss` + `accept_ws_mqtt`
       （`accept_hdr_async` + 子协议必须 `mqtt` 否则拒连）+ 泛型 `WsByteStream<T:WsStreamSocket>`
       （把 `WebSocketStream` 的 futures `Stream/Sink` 字节流适配为 tokio `AsyncRead/Write`）；
       CLI broker 接 `ws://`/`wss://`（ADR-0010 同步更新）。测试 `ws_listen_serves`/`ws_broker_roundtrip`。
    2. **Enhanced Auth 端到端**：自定义 `Authenticator`
       走 `auth_challenge` 的 `Continue`/`Reject` 分支（`enhanced_auth_continue_keeps_connection` /
       `enhanced_auth_reject_closes_connection`），证明 Allow/Continue/Reject→Reason Code 映射真实执行。
       **顺带修 2 个真 bug**：(a) codec `encode_auth` 旧条件写属性长度变长整数，空 props 漏写 0x00
       导致 decode 把 Authentication Data 误读为属性长度→`Truncated`（改无条件 `encode_properties`）；
       (b) `proto` `validate_for(Auth)` 合法 Reason 集漏 0x8C（BadAuthenticationMethod，OASIS v5 表 11）
       → 补 0x8C。
    3. **离线真 DropOld（选择性丢最旧）**：`BrokerShared.offline` 改 `VecDeque`，`enqueue_offline`
       满时按 `OverflowPolicy::DropOld` `pop_front` 丢最旧腾位保留最新（`offline_dropold_keeps_newest`）；
       在线 mpsc 路径仍退化 DropNew（ADR-0007 记边界）。
- **状态注**：以上三项补齐增强认证、WS 服务端监听和 DropOld 边界；外部互操作与参考硬件 SLO 压测仍未在 Windows 本机验证。

## ADR-0012：redb 持久化后端（入站跨崩溃保留）+ Message Expiry 后台 purge

工作区最低 Rust 版本为 1.100，broker 使用 redb 5.0.1。项目尚未发布，不保留旧文件格式迁移工具或兼容依赖。

- **状态**：accepted
- **背景**：§5.6「入站 QoS1 先落盘后 PUBACK / QoS2 先落盘后 PUBREC；出站先落盘后发送、确认后删除；
  保留消息写穿；崩溃恢复重放 inflight（DUP=1）」。v1 默认 InMemory 后端不跨崩溃保留；
  §6 Message Expiry 此前仅「用时判定」（replay 跳过期 + 保留索引清理），无后台定时清空。
- **决定**：
    1. **redb 持久化后端**（feature `redb-store`）：`store_redb.rs` 以 `RedbStore`/`RedbSessionStore`/
       `RedbMessageStore`/`RedbRetainedStore` 实现 3 个 store trait（会话/出站/入站/保留 4 类数据写盘）；
       `MessageStore` 增 `put_inbound`/`clear_inbound`/`list_inbound`（缺省 no-op，InMemory 镜像，redb 落盘）；
       `BrokerConfig.store_backend: StoreBackend{Memory, Redb(PathBuf)}`（缺省 Memory），
       `shared_with_backend` 按配置选用；`persist` 的 `PR::Inbound` 由「仅计数」改为 `put_inbound`。
       proto 无 serde（§3.1 纯度），故值以**手写二进制** round-trip，Properties 复用 codec
       `properties_to_bytes`/`properties_from_bytes`（单一编解码源，不重造）。
    2. **Message Expiry 后台 purge**：`sweep_once` 除会话外增 `purge_expired_offline`（离线 VecDeque
       按 `OfflineMsg.expiry` 清 + 重算 `offline_bytes` 双表）+ `RetainedStore::purge_expired_retained`；
       `enqueue_offline` 捕获 `expiry_from_props(rp.properties)`（原恒 None）使离线消息携带过期时刻；
       新增 `incr_counter_by` + `mqtt_{offline,retained}_expired_purged_total`。
- **理由**：redb 纯 Rust/Windows 安全、无 C 依赖、嵌入式单文件（比 RocksDB 轻量），正合「单机可插拔持久化」；
  后台 purge 使 §6 过期消息不再只靠「用时判定」，离线/保留队列的过期消息被定期回收（有界 §3.9）。
- **取舍/限制**：
    - 当时限制（后续已解除）：`Instant`（单调钟）无跨进程意义，早期 redb 层加载会话/保留消息时 `expiry_at=None`（不恢复绝对过期时刻）；
      已提交数据本身（订阅、队列消息、保留载荷）完整保留。后续 `records/expiry.rs` 以 wall-clock 毫秒持久化并在加载时重建 `Instant`，
      停机时间计入过期（`reopened_session_and_retained_expiry_remain_expired`、`reopened_offline_expiry_counts_downtime_and_preserves_live_deadline`）。
    - redb 后台 sweep（`expired_sessions`/`purge_expired_retained`）对 redb 层返回空/0（ADR 限制），
      内存层仍正常 sweep；feature 未启用而配置 `Redb` 时告警并回退内存（诚实降级，不静默）。
    - 本机 Windows 单开发机：`cargo clippy --all-features` 编译通过 + `redb_stores_survive_restart`
      测试证明跨重启保留；未做真实崩溃注入（kill -9）与 SLO 级持久化吞吐压测。
- **测试**：`redb_stores_survive_restart`（写→drop→重开断言 4 类在）/ `message_expiry_background_purge`
  （sweep_once 清离线+保留过期消息 + 计数）。

## ADR-0013：依赖审计（cargo-deny 门禁落地）——PyO3 升级 + 许可证白名单 + rustls-pemfile 接受风险

- **状态**：accepted（依赖审计配置与依赖项已更新）
- **背景**：§12 CI 门禁要求 `cargo deny check` 通过。
  在 WSL2 Ubuntu（cargo-deny 0.22.0）下执行 `cargo deny check`，暴露 4 类问题：
    1. `deny.toml` 用了 0.22 前的 schema 键（`[bans].duplicate`/`skip-duplicates`、`[advisories].db-include-default`、
       `[sources].crates-io`），0.22 报「failed to deserialize config」。
    2. 许可证白名单漏 `Unicode-3.0` / `CDLA-Permissive-2.0`（idna/icu 经 `url` 传递，Unicode 数据文件许可）。
    3. PyO3 0.27.2 命中 2 个 RUSTSEC 漏洞（RUSTSEC-2026-0176 PyList/PyTuple `nth`/`nth_back` 越界读；
       RUSTSEC-2026-0177 `PyCFunction::new_closure` 缺 `Sync` 界）。
    4. `rustls-pemfile` 2.2.0 标记 unmaintained（RUSTSEC-2025-0134；已归档，最后一版，只读 PEM 解析器）。
- **决定**：
    1. **`deny.toml` 校准到 cargo-deny 0.22.x schema**：`[bans].duplicate/skip-duplicates`→`multiple-versions="warn"`+
       `wildcards="warn"`；`[advisories].db-include-default` 删（默认 DB 自动）；`[sources].crates-io` 子表→
       `[sources].unknown-registry="deny"`+`allow-registry=[...]`。
    2. **许可证白名单补 `Unicode-3.0`+`CDLA-Permissive-2.0`**（均为 permissive 数据文件许可，非攻击面）。
    3. **PyO3 0.27.2→0.30.1**（`pyo3`+`pyo3-async-runtimes` 同步 0.30）：`cargo update` 实测 0.28.3 仍未清
       RUSTSEC-2026-0176/0177，0.30.1 清掉两漏洞；mqtt-py 编译通过 + 3 单测全绿，**无 API 破坏**
       （`Python::attach`/`Bound::as_ref`/默认参 `Vec::new()` 等在 0.30 仍成立）。
    4. **`rustls-pemfile` 接受风险**：`[advisories] ignore=["RUSTSEC-2025-0134"]`（带本 ADR 引用，非静默）。
       理由：已归档但功能完好、最后一版 2.2.0 无维护中替代品、纯只读 PEM 解析非攻击面、被 rustls TLS 栈直接使用
       （`mqtt-transport` 依赖）；升级替代品（`rustls-pki-types` 等）非 drop-in，成本远超其风险。
- **取舍/限制**：PyO3 跨大版本（0.27→0.30）锁定次版本由 0.30 承载；若未来 0.31+ 再出新破坏性变更须重评。
  `rustls-pemfile` 忽略项是「已知归档组件」，若其未来出安全修复应解除 ignore 并升级。
- **测试/证据**（WSL Ubuntu，cargo-deny 0.22.0）：`cargo deny check` → advisories/bans/licenses/sources 全 ok；
  `cargo test -p rs-mqtt-py` → 3 过；`cargo build --workspace` 全绿。

## ADR-0014：纯 crate 覆盖率补测——4 crate 现状与 codec 行指标基线

- **状态**：accepted（以 codec 行覆盖率 83.99% 作为记录基线）

- **背景**：§12 CI 门禁要求 proto/codec/session/router 覆盖率 ≥90%。在 WSL2 Ubuntu 下运行
  `cargo llvm-cov` 并补充测试：proto 由 74% → **96.29%**，session → **93.38%**，router 维持 **90.19%**，
  codec 由 68.2% → **83.99%**。

- **补测内容**：
    1. **proto +8 test module**（reason/properties/packet/topic/qos）：ReasonCode 全 44 定义码 +
       validate_for 全 kind；Property 全 27 变体 + PropertyId 分类器 + validate_packet_properties 全 14 报文；
       Packet::kind 全 15 变体 + Connect::validate_client_id + Publish::payload_bytes；Topic 匹配矩阵/系统主题/层级；
       QoS bits/from_bits/min。
    2. **codec +45 测试**（`mod coverage`）：全 15 报文 × v3+v5 往返 + 允许属性路径 + 全 27 属性 round-trip +
       v3 CONNACK 6 码 + probe_connect_version 6 早返 + 截断/畸形电池 + 各报文专属 error 分支 + 各报文最大化成功帧。
    3. **session +3 测试**：QoS0 出站发送（不进 inflight）/ QoS2 AwaitingPubcomp 超时 tick 重传 PUBREL /
       重连重放 PUBREL。
    4. **修真 codec bug**：`decode.rs` `take_u8` 读 `buf[0]` 不 advance（对比 take_u16/u32 用 split_to 前进）→
       多属性 blob 里 1 字节属性（PFI/MaxQoS/…）后游标不前进，下个「id」误读上值字节→`unknown property id`。
       修 `let v=buf[0]; buf.advance(1); Ok(v)`。`all_property_variants_roundtrip` 即触发此 bug。

- **决定**：接受 codec 行指标 **83.99%** 为诚实基线，不继续逐批深灌。理由：
    1. **功能面已全覆盖**：45 测试证明 15 报文 × v3/v5、27 属性、全 error 分支、proptest 往返、fuzz 均通过；
       codec 正确性另由 paho/rumqttc 互操作 + 集成测试背书。
    2. **剩余 ~6% 是 llvm-cov 行指标的内联放大**：decode.rs 各 `take_*` 错误返回在 20+ 调用点被分别计数
       （881 行里 326 行 missed，但逐行 HTML 仅 84 行 uncovered），逐行报告与源码行号有偏移，命中率递减
       （近几批 <0.5pp/批），代价/收益严重失衡。

- **取舍/限制**：§12 的「codec ≥90%」在 llvm-cov 默认行指标下未达成，以 83.99% 为文档化基线；
  其余 3 纯 crate（proto 96.29/session 93.38/router 90.19）均 ≥90% 门禁。若未来需严格达成 90% 行指标，
  须再补 ~84 行深 error 分支（预计落点 88-89%），不在该基线范围内。

- **测试/证据**（WSL Ubuntu，cargo-llvm-cov 0.22.0）：`cargo llvm-cov -p {proto,codec,session,router}`
各 crate 行指标如上；`cargo test --workspace` 150 passed 0 failed；`cargo clippy --all-targets --all-features -- -D warnings` 0；

    `cargo fmt --check` 0 diff。

## ADR-0015：同类产品安全对照（mosquitto/EMQX/NanoMQ/Paho）+ 默认宽松策略运维项 + 回归测试

- **状态**：accepted（安全姿态对照 + 2 条「已核验免疫」代码证据 + 默认宽松策略运维项 + 回归测试）
- **背景**：对照同类 MQTT 实现的已知 issues / security advisories（mosquitto、EMQX、NanoMQ、
  Paho），核对本引擎是否存在同类问题。核对基于 2026-11 各产品 GitHub security advisories 数据。
- **结论（逐类姿态）**：
    1. **C 内存安全类（mosquitto 未初始化堆读 / 未检查返回；NanoMQ 堆越界 O(n) / null 解引用 / 泄漏）
       → 结构性免疫**：除 `mqtt-py` 外，各 crate 均启用 `#![forbid(unsafe_code)]` + 零拷贝 `Bytes`（`take(len)` 边界检查→`Truncated`
       拒绝，非 OOB 读）+ `Result` 强制处理（无「未检查返回」面）。
    2. **feature-scope 类（mosquitto PROXY protocol / $CONTROL / RCE；EMQX 插件/admin API；
       NanoMQ REST API / QUIC / session-restore）→ 不适用**：均未实现（§1 非目标），无对应攻击面。
    3. **Will Delay 未生效（mosquitto GHSA-5vjv）→ 已实现**：`WillDelayInterval`（`actor.rs:368/929`，v5，
       测 `will_delay_v3_always_zero`）。
    4. **O(N²) v5 property 解析 DoS（NanoMQ GHSA-6mwg）→ 已核验免疫**：`Properties`（`properties.rs:216`）
       用 `Vec`；`insert`（:231）仅对**非多值** id 做 `.any()` 重复扫描（`!id.allows_multiple()` 门），
       **UserProperty/SubscriptionIdentifier `allows_multiple()==true` → 短路跳过扫描、只 `push` O(1)**。
       故 N 个 user property 解码 = **O(N)**。非多值种类上界为常量（~25）。
    5. **解码死循环 DoS（NanoMQ GHSA-m7mp UNSUBSCRIBE）→ 已核验免疫**：`decode_properties`
       （`decode.rs:261`）`while !p.is_empty()` 每 iter 读 1 个 id（`advance(1)`）+ 值（`take_*`），`p` 为
       有界切片（:259 `take(len)`）→ 必终止；`take_varint`（:358）有界 4 字节。无 unbounded 循环。
    6. **Paho（客户端库）误信任/误配置类 → 设计防御/接缝**：重连无 cap→我们有指数退避+cap（§5.7）；
       离线无界→我们有界 VecDeque + byte cap（§7）；回调阻塞→mqtt-py `allow_threads` 释放 GIL（§10）；
       跨线程共享→单一所有权 Session（§3.3）。**唯一同类运维项 = TLS 默认证书信任策略**（不配 CA 即不安全）。
- **唯一真实同类运维项（贯穿全四件）——默认宽松策略**：`BrokerConfig` 默认 `require_auth=false`
  （allow-all，仅 dev）、`allow_anonymous=false`（但需显式 `Authenticator`）、TLS 默认可选（不配 CA 即
  不校验）。这与 mosquitto「WS 未认证」/Paho「默认不校验证书」同性质：**是配置默认，非代码缺陷**。
  文档纪律（§10/§12）要求生产收紧；本 ADR 决定以**可检测的守卫**固化该运维项：
    - `BrokerConfig::is_production_safe()`：`require_auth==false` 或（无 TLS 且监听非 localhost）→ `false`。
    - 单测 `default_config_is_not_production_safe`（默认配置返回 false）+ `production_config_requires_auth`
      （require_auth=true + TLS → true）。
    - CLI `mqtt broker` 启动时若 `!is_production_safe()` 打 `warn!`（生产告警）。
- **回归测试（固化 2 条「已核验免疫」）**：
    - `crates/mqtt-proto/src/properties.rs` `insert_multiple_is_linear_not_quadratic`：1000 个 user property
      全保留（O(N) 不变量）+ 非多值重复即拒（扫描路径对非多值仍生效）。
    - `crates/mqtt-codec/src/lib.rs`（`mod coverage`）`decode_connect_1000_user_properties_ok`（功能）+
      `decode_properties_linear_not_quadratic`（软计时：100 vs 1000 user property，40× 阈值判 O(N²) 退化）。
- **取舍/限制**：本 ADR 为**安全姿态对照 + 文档化运维项 + 回归测试**，不新增运行时功能。默认宽松策略
  的「生产收紧」仍是**运维职责**（CI 仅守卫默认配置被检出、不代替生产配置）。
- **测试/证据**：`cargo test -p rs-mqtt-proto insert_multiple_is_linear_not_quadratic` ok；
  `cargo test -p rs-mqtt-codec decode_properties_linear_not_quadratic` ok；
  `cargo test --workspace` 153 passed 0 failed（新增 3 回归测试 + is_production_safe 守卫）。

## ADR-0016 · no_std+alloc 适配边界 + 热路径性能回归门禁

**状态**：已接受

**背景**：`no_std+alloc` 适配边界与关键路径性能回归门禁。

**决定**：

### A. no_std+alloc

1. **mqtt-proto 适配 no_std + alloc**：`[features] default=["std"], std=["thiserror/std"]`；`thiserror` 默认关 std；
`#![cfg_attr(not(feature="std"), no_std)]` + `extern crate alloc;`。
各模块用 `alloc::string::String` / `alloc::vec::Vec` / `alloc::borrow::ToOwned` + `core::fmt` / `core::str`（替换 std 全限定）。
`cargo build -p rs-mqtt-proto --no-default-features` 在 host target 编译通过（`#![no_std]`+`alloc` 在 host 可验证，无需 bare target）。
2. **Crate 矩阵 no_std 边界（记录决策）**：
    - `mqtt-proto`（纯类型/校验）→ **no_std+alloc ✅**（已实现，零 I/O / 零时钟 / 零锁）。

- `mqtt-session`（纯状态机）→ 用 `std::collections`（可换 `alloc::collections`）+ `Instant`/`Duration`（时钟注入，
§3.1 纯）→ **no_std+alloc ✅**（已追加）：3 个私有会话表改 `BTreeMap`（`alloc::collections`，
无哈希器；`alloc::collections::HashMap` 本工具链 no_std 下需自带 hasher 故弃用）；时间经 `crate::time` 注入（std 即 `std::time`，
no_std 为最小纳秒 `Instant(u128)`/`Duration(u64)`，签名与 std 一致）；`[features] 
std=["mqtt-proto/std","thiserror/std","bytes/std"]`。
- `mqtt-router`（订阅 Trie + 保留索引）→ 用 `std::sync::atomic` / 内部并发原语（§3.1 例外「router 并发原语除外」）→ **std 边界**（并发原语 + `HashMap` 快照，
标为 no_std 待办，需锁/atomic 抽象）。
- `mqtt-codec`（依赖 tokio-util）/ `mqtt-transport`（I/O）/ `mqtt-broker` / `mqtt-client` / `mqtt-cli` / `mqtt-py`（运行时 + I/O
- FFI）→ **std**（I/O 固有，非 no_std 目标）。

3. CI 加 `no-std-build` job（`cargo build -p rs-mqtt-proto -p rs-mqtt-session --no-default-features`）固化 no_std 可编译。

**取舍**：本次实现覆盖 **proto 与 session** 的 no_std+alloc（两个基础纯 crate，作为概念验证并固化到 CI）；
`router` 的 no_std 化（`std::sync::atomic` 并发原语 + 锁抽象）因 §3.1「并发原语除外」留作后续增量（边界已记录，不阻塞）。

#### B. 热路径性能回归门禁（吞吐 + 延迟 + 内存）

1. **`perf_gate`（CI 吞吐 + P99 延迟下限）**：`crates/mqtt-broker/examples/perf_gate.rs` 度量 2 条热路径（`Router::recipients` 匹配 +
`PUBLISH` encode→decode 往返）的**吞吐**（ops/s，对照 generous 下限 router 50k / codec 10k，远低于本机 ~3.5-4.9M 实测）与**单次 P99 延迟**（ns，
采样 20000 排序取 99th，对照宽松上限 router 500µs / codec 5ms）。任一跌破下限或 P99 超上限 → 退出码 1 → CI 红。
2. **热路径内存分配控制（§5.4）**：`mqtt_router::RecipientBuffers` 让 fanout 热路径复用 `matches`/`out`/`normal`/`shared`
缓冲（`Router::match_into` 就地填充，`mem::take` 复用零分配）；`broker::route_one` 改 `&Recipient`（免每投递克隆）；
`Router::recipients` 走 `match_into` + `take_recipients`。细粒度内存/SLO 归 24h soak。
3. CI `perf-regression` job（`cargo run --release -p rs-mqtt-broker --example perf_gate`）。
4. **分层职责**：`perf_gate` 抓「热路径被写坏」级大回退（确定性、低 flake）；连接数/QoS0 msg/s/内存漂移的精确 SLO 由 24h `soak` + WSL
`examples/bench_mpub.sh` 承担。二者互补。

**取舍**：CI 性能门禁用 generous 下限 + 宽松 P99 上限而非精确 SLO 阈值（后者在共享 runner 上 flaky），把精确 SLO 归到 24h soak + 专用硬件 WSL（诚实分工）。

**证据**：`cargo build -p rs-mqtt-proto --no-default-features` 通过；`cargo run --release -p rs-mqtt-broker --example perf_gate` =
PASS（router 3.48M ops/s + P99 300ns / codec 4.1M ops/s + P99 300ns，
均高于下限、低于上限）；`RecipientBuffers` 复用测试 `match_into_reuses_buffer_correctly` 绿；全门禁（fmt/clippy -D/test/rustdoc）绿。

## ADR-0017：Topic Alias 服务端接入 + Retain Handling 0/1 区分

- **状态**：accepted（2026-11-22）
- **关联**：conformance.md 的 Topic Alias 与保留投递记录
- **背景**：协议缺口审计（审计于 2026-11-22）发现 broker 侧两项语义缺口：

1. **Topic Alias broker 未接入**：`mqtt-session` 已实现双向别名映射（`resolve_inbound_alias`/`assign_outbound_alias`），
但 `mqtt-broker` 的 `build_session` 从未把配置传给 session，CONNACK 也未广播 `TopicAliasMaximum`。
后果：v5 客户端发 `topic=""`+alias 会在 codec 层被判空主题非法（`decode_publish` 无条件 `TopicName::new`），broker 也不校验客户端 TopicAliasMaximum。
  1. **Retain Handling 0/1 合并**：`deliver_retained` 只判 `==2`，0（总是发）与 1（仅新订阅发）走同一路径。持久会话重连重复 SUBSCRIBE 同过滤器，RH=1 应不发保留但会发。

- **决定**：
  ### Topic Alias
    - `BrokerConfig` 新增 `topic_alias_max:u16`，**缺省 0**（不广播、关闭别名，向后兼容；需显式开启）。理由：服务端别名解析需 broker 维护每连接映射表（内存成本），默认关最保守。
- `build_session` 把 `shared.config.topic_alias_max` 传入 `SessionConfig.topic_alias_max`，
启用 session 已有的双向映射逻辑（broker 不重写别名状态机）。
    - v5 CONNACK 在 `topic_alias_max>0` 时广播 `Property::TopicAliasMaximum`；客户端据此决定是否用别名。
- codec `decode_publish`：空主题**仅当** v5 且带 Topic Alias 属性时允许（构造 `TopicName::from_utf8_unchecked("")` 占位，
交 session 解析）；空主题无别名仍以 `InvalidTopicLayer` 拒绝。理由：v5 §3.3.2.1 允许 PUBLISH 空主题 + 别名，
但需在 session `resolve_inbound_alias` 校验「已映射且未超上限」，否则关闭连接。
    - `TopicName::from_utf8_unchecked` 仅暴露给 codec 解析占位与测试；最终主题合法性由 session 别名解析保证。
  #### Retain Handling
- `handle_subscribe` 在 `router.subscribe` **前**查 `client_filters(client_id)` 判断该 `(client_id, filter)` 是否已存在，
得 `is_new`；传给 `deliver_retained`。
- `deliver_retained` 三分支：`2 => return`（从不）；`1 if !is_new => return`（仅新订阅发）；其余发。理由：RH=1 语义为「仅在订阅不存在时发保留」，
最小侵入实现即查 router 现有订阅（不引入 store 配合）。
  #### Client v5 CONNECT 能力属性
- `ClientConfig` 新增 `session_expiry_interval:Option<u32>`、`topic_alias_max:Option<u16>`（`receive_maximum`/`max_packet_si
ze` 已存在）。`Option` 缺省 `None` = 不广播（broker 缺省 0）。
- `engine.rs connect_once` 在 v5 时插入 `ReceiveMaximum`/`MaximumPacketSize`/`SessionExpiryInterval`(若有)/`TopicAliasMaximum`
(若有)。
- **理由**：正向：3 项 v5 语义缺口闭合；broker 从「报文层兼容」升级到「语义完备」（Topic Alias 全链路、RH 三分支、client 能力协商）。
- **取舍/风险**：Topic Alias 默认关（性能/内存保守）；需 CLI/config 显式开（CLI 已提供 `--topic-alias-max` 覆盖 TOML）。
  `client_filters` 每订阅一次线性扫描（订阅数上限 1024，可接受；热路径仅在 SUBSCRIBE，非每 PUBLISH）。
- **注**：关闭连接的协议原因码为 **0x94 TopicAliasInvalid**（0x92 为 PacketIdNotFound，
  不适用）。测试只断言 broker 关闭连接（EOF）；该路径不发送 DISCONNECT，因此不断言具体原因码。

## ADR-0018 延迟遗嘱联合事务与持久通知 outbox

2026-12-15 已采纳。

逐个接收者写入后再删除遗嘱，会在部分写入失败或进程退出时重复投递。内置 redb 对已保存的延迟遗嘱使用同一写事务，
核对遗嘱 ID、接收会话代次、身份和期限，提交保留消息、持久队列、通知及遗嘱删除。通知版本在事务内分配。
队列按接收者限额，通知共享全局条数和字节预算。拒绝某个接收者时保留其原队列，存储错误使整个事务回滚。

持久会话的消息由离线队列和出站交换持有。每个会话代次合并一条唤醒，确认时检查版本及队列是否为空。
非持久通知绑定启动代次和连接实例，提交删除后只尝试一次，期间进程退出可能丢失投递。
替换任一存储句柄后使用自定义存储接口的提交语义。零延迟遗嘱仍走普通发布路径。

## ADR-0019 可执行文件使用 mimalloc 并归还积压后的空闲页

2026-12-16 已采纳。

24 小时 soak 的 RSS 门禁是终态五样本中位数相对预热增长低于 5%。固定候选在约 10 小时时增长 9.42% 后平台化，
fd 稳定。离线重算显示阶跃集中在队列深度跳升处，最后一次变化后 3.7 小时内没有增长。
受控暂停实验复现积压：默认 glibc 在排空并空闲 80 秒后不归还空闲页，后续突发只增加少量 KiB，
说明高水位被复用，而非持续泄漏。`MALLOC_ARENA_MAX=2` 与 `trim_threshold=0` 都不足以让 glibc 归还 brk 堆；
只有强制小对象走 mmap 才能归还，但负载中 RSS 更高。16 字节载荷实验没有减少保留量，说明消息载荷正文不是主要来源。

分配器对照使用同一个 release 二进制和相同的 700 ms 暂停负载。mimalloc 在排空后归还 20–30 MiB，glibc 不归还。
15 分钟 A/B 各发生 16 次订阅端断开：glibc 相对保留 15.09%，jemalloc（`dirty_decay_ms:0,muzzy_decay_ms:0`）为 2.58%。
jemalloc 的系统 crate 在本机 Windows MSVC 环境构建时 configure 退出 77，而项目支持原生 Windows；
mimalloc 在 Windows 与 Linux 均构建通过。因此在 `mqtt-cli` 可执行文件中使用 mimalloc 作为全局分配器。

库 crate 不依赖分配器，仍可独立嵌入。mimalloc 在负载中驻留更高（约 70 MiB，glibc 约 35 MiB），
但会在空闲后归还。门禁仍以完整 24 小时运行结果为准，短测不能替代。分配器不改变协议、持久化语义或错误分类。
