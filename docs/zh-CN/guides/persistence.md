---
title: "持久化（redb）"
lang: zh-CN
description: "启用基于 redb 的 broker 持久化，保留会话、保留消息与崩溃恢复数据。"
tags:
  - docs
status: new
---

## 持久化（redb）

目标：broker 重启后恢复**已提交**数据（会话、离线消息、出站交换、入站持久化、保留消息）。
默认后端是内存（无跨崩溃保留）；`redb-store` feature 提供嵌入式 KV 持久化（ADR-0012）。

### 1. 启用

redb 是可选 feature，需构建时开启：

```bash
cargo build -p rs-mqtt-cli --features redb-store
```

!!! note "redb-store feature"
    CLI 的 `redb-store` feature 启用 broker 后端。配置选择 `Redb` 而未编译该 feature 时，
    启动会在绑定任何 listener 之前失败。

程序化（Rust，`BrokerConfig`）：

```rust
use mqtt_broker::{BrokerConfig, StoreBackend, shared_with_backend};

let cfg = BrokerConfig {
    store_backend: StoreBackend::Redb("data.mqtt.redb".into()),
    ..BrokerConfig::default()
};
let shared = shared_with_backend(cfg)?;
```

CLI 配置文件（`--config broker.toml`，serde 外部标记）：

```toml
# broker.toml
store_backend = { redb = "data.mqtt.redb" }
```

完整的 broker TOML 字段、默认值及 CLI 覆盖规则见[配置文件](configuration.md)。

### 2. 语义

- **会话**：保存主体和完整订阅选项，包括 QoS、No Local、RAP、Retain Handling 和 Subscription Identifier。
  过滤器保留空层级和共享前缀；订阅变化在 SUBACK／UNSUBACK 前提交。启动恢复经过 ACL 检查的路由，
  使重启后的离线新消息在发布方收到确认前落盘。包含多个已接受过滤器的 SUBSCRIBE 在 retained 投递前
  只快照一次路由集合。
- **离线消息**：由 `MessageStore` 持有，每条消息在同一后端事务中从离线队列转入出站交换，之后才发送 PUBLISH。
  重放遵循对端接收窗口，尚未交接的消息继续留在存储中。持久订阅者在线时的 QoS 1／2 投递也先进入该队列，
  再确认发布方，避免断开／接管丢弃等待消息；在线时同样使用 `offline_queue_max_entries/bytes` 上限及溢出策略。
  内置 redb 后端为每条离线消息单独保存记录，并在每个 client 的元数据头中维护下一序号、条目数与计费字节数；
  入队、提升与过期清理只改动相关条目，旧单 blob 队列仍可读取，并在下次写入或清理时惰性迁移。
  重放时内置 redb 后端按当前发送窗口（最多 64 条）快照队首消息，将过期或超限丢弃与全部提升的
  出站交换在同一事务提交后再发送 PUBLISH；过期或超限计数仅在提交成功后增加。
  内存、自定义及已替换句柄保持逐条顺序重放。
- **retained 订阅投递**：每个动作批次最多处理 64 条匹配的 retained 消息；内置 redb 后端在发送
  该批 PUBLISH 前一起提交对应的出站交换记录，同时保持 retained 顺序、过期过滤、超限丢弃、
  Retain Handling 与 SUBACK 顺序。
- **持久化发布批次**：`shared_with_backend` 选择 redb 且三个存储句柄均未被替换时，
  一个动作阶段的保留消息更新、持久／离线接收者队列写入及交换记录在同一 redb 事务中提交，
  成功后才发送依赖的 PUBACK／PUBREC／PUBCOMP。单个接收者队列配额拒绝只丢弃该接收者；
  普通发布的保留配额拒绝回滚整个阶段，Will 仅跳过保留写入。内存存储与自定义或已替换句柄
  保持逐调用顺序语义。批次边界存储错误以 `operation="publication_batch"` 计一次
  `mqtt_store_errors_total`。
- **入站 QoS1**：入站日志写入与清除并入发布批次后在 PUBACK 前提交（顺序存储仍在 PUBACK 写出后清理）；
  **QoS2**：先落盘后 PUBREC，收到 PUBREL 时投递一次，投递、保留更新、接收者队列与入站清理
  在同一批次提交后才发送 PUBCOMP。入站与出站编号相互独立。
  QoS 1 PUBLISH 复用尚待 PUBREL 的入站 QoS 2 编号时，原记录保持不变。
  MQTT 5 返回 PUBACK `0x91`（报文标识符已占用），MQTT 3.1.1 关闭连接。
- **出站**：保存原 PUBLISH、握手阶段和发送序号；收到成功 PUBREC 后，先保存等待 PUBCOMP 的阶段再发 PUBREL。
  恢复使用原编号，等待 PUBCOMP 时重发 PUBREL，否则以 DUP=1 重发 PUBLISH；存储保留完整主题，不保存连接别名。
  清理某 client 的入站／出站记录及清理恢复的超限出站记录时，内置 redb 每次调用只使用一个事务；
  没有记录需要清理时不提交。
- **重放窗口**：遵守新连接窗口，编号回绕后仍按原发送顺序恢复；超过连接通道或窗口容量的记录继续保留。
  PUBREL 不消耗 PUBLISH 配额。Clean Start 和会话过期清除两个方向的交换状态。
- **会话保留**：MQTT 5 Clean Start 只重置旧会话，新会话断线保留由 Session Expiry Interval 决定；
  MQTT 3 仍按 Clean Session 处理。
- **延迟遗嘱**：保留消息、持久接收者队列、通知 outbox 与遗嘱删除联合提交；会话代次防止旧路由投向新会话。
  会话删除原子清理元数据、交换、离线队列与持久唤醒通知。
  `will_outbox_max_entries` 和 `will_outbox_max_bytes` 限制独立通知预算；持久唤醒按会话合并，
  非持久通知绑定原连接与启动代次。非持久通知先提交删除，再向通道尝试一次，之后崩溃可能丢失该投递，
  不提供端到端恰好一次保证。
- **Message Expiry**：后台 `sweep_once` 定时清理过期离线/保留消息（`mqtt_{offline,retained}_expired_purged_total` 计数）。
  删除会话时持有同 client-ID 准入锁，跳过活跃／清理中实例并重新检查当前期限；retained 删除在写事务中
  重新检查期限，保留初次扫描后提交的新值；内置 redb 扫描按提交批次最多处理 64 条过期 retained 消息或
  离线 client 队列，未删除条目的批次不提交，提交失败回滚整批。
  会话、离线和 retained 期限以墙钟毫秒写盘、以单调时间在进程内计时；停机时间计入过期。
  主机墙钟变化会影响重启时重建的期限。
- **失败传播**：存储方法返回 `StoreResult`，区分记录不存在、后端失败与记录损坏；读取或提交失败会阻止依赖该操作的确认或发送。
  首次订阅的 retained 投递进入完整动作执行器，保留属性、QoS 和 RETAIN=1。
- **保留消息预算**：`retained_max_entries` 和 `retained_max_bytes` 限制保留主题总数与计费字节数（0 = 不限；
  默认 10 000 条 / 64 MiB）。计费 = UTF-8 主题 + 载荷 + 编码后属性。
  内置 redb 存储在事务内维护保留消息的条目／计费字节计数，配额检查不再逐条扫描；
  缺少计数时在打开或首次写入时扫描回填，直接写保留表会使缓存失效，`matching`/`list`
  仍完整扫描记录。
  超限时 RETAIN=1 的 PUBLISH 被拒绝：QoS 1 返回 PUBACK `0x97`，QoS 2 返回 PUBREC `0x97`；
  已有保留值保持不变。

### 3. 客户端本地持久化

客户端本地存储与 broker redb 相互独立。Rust 使用
`ClientConfig::persistence_path(path)`，Python 在 `pyrs_mqtt.Client`/`AsyncClient`
上使用 `persistence_path`（与 `clean_start` 同为仅关键字参数）。

- 存储文件带版本与校验和，通过原子替换写入。保存已确认订阅（完整选项）、离线发布、
  带报文 ID／阶段／顺序的出站 QoS 1／2 交换，以及入站 QoS 2 交换。
- 重启后未确认／排队发布按原顺序重放，已在接收端报告中完成的交换从磁盘清除。
  CONNACK 表示 broker 没有会话（`session_present=false`）时自动重新订阅已保存订阅；
  broker 保留会话时直接恢复交换，不重复订阅。
- 文件绑定客户端 ID、broker URI、用户名与协议版本。损坏文件、其他身份配置或同一路径
  并发占用会在网络访问前失败且不改写原文件；`clean_start=true` 清除已保存状态；文件
  不保存密码。
- 本地检查点失败返回 I/O 错误，不宣称接受成功，也不发送该发布。客户端本地持久化不改变
  Python asyncio 事件投递与控制面语义。

示例：

```rust
let config = mqtt_client::ClientConfig::new("mqtt://127.0.0.1:1883", "sensor-1")
    .clean_start(false)
    .session_expiry_interval(Some(3600))
    .persistence_path("sensor-1.state");
```

```python
client = pyrs_mqtt.Client(
    "mqtt://127.0.0.1:1883",
    "sensor-1",
    session_expiry_interval=3600,
    clean_start=False,
    persistence_path="sensor-1.state",
)
```

### 4. 验证与限制

- `redb_stores_survive_restart`：写 → drop → 重开断言 4 类数据在（跨重启保留）。
- `tests/persistence.rs`：重开 redb 后通过真实连接完成 QoS 1／2 交换，覆盖 PUBREL 阶段、入站 QoS 2、
  原编号／顺序及窗口为 1 的恢复。
- 在对端收到 PUBREC 或 PUBREL 后中止连接任务并重开 redb，验证入站消息仅投递一次、
  出站 PUBREL 沿用原包编号，并在握手完成后再次重开确认待处理记录已清除。
- 旧 PUBLISH-only 记录继续可读；旧实现未保存的阶段与顺序无法重建，按等待 PUBACK／PUBREC 和编号顺序解释。
- 未配置客户端存储时，客户端只在内存中保留重连状态：Session Present 为真时恢复交换，
  新 broker 会话则重新发布应用消息，可能重复先前投递。broker 的 redb 不提供客户端磁盘
  存储；跨进程重启请使用上文的客户端 `persistence_path`。
- 缺少主体的旧会话不能建立归属，因此拒绝恢复。旧 `queued_outbound` 元数据不是持久离线队列；
  当前离线消息只通过 `MessageStore` 保存。非空旧队列会使启动／恢复失败，保留原数据，须显式迁移。
- 回归覆盖单窗口重放、完整订阅快照、重开后的过期、离线新消息持续落盘、retained 交换、后端读取／同步提交失败、
  损坏记录和原子离线交接；真实 CLI 进程强制结束后重启验证 retained 恢复。
- 确定性回归还覆盖在线投递恢复、暂停旧实例清理、过时过期扫描、PUBCOMP 前入站清除失败、
  恢复后包 ID 复用及扫描与删除之间替换 retained。
- `cargo test --locked -p rs-mqtt-broker --features redb-store --lib store_redb::tests`
  在会话、离线、出站、入站和保留消息五类表的后端写入时注入 `StorageFull`，重开后核对上次提交值并验证恢复写入。
- `store_redb::tests::publication` 与 `actor::tests::publish_batch` 验证 QoS 0／1／2 单提交发布阶段、
  保留消息与多接收者扇出、Will 配额容忍、单个接收者队列配额拒绝、必需／可选保留配额拒绝回滚、
  确认前注入提交失败及重开持久化；`actor::tests::subscribe_batch` 验证多过滤器路由单次快照、
  有界 retained 投递提交次数、保留顺序及持久出站状态；`store_redb::tests::exchanges` 与
  `actor::tests::packet_size::redb::oversized_restored_outbound_records_clear_in_one_commit`
  验证单提交交换清理、无变更跳过提交与回滚。
- `scripts/persistent_ack.py --subscribers N` 与 `--online-subscribers N` 为 Linux redb 确认探针增加
  N 个离线及／或 N 个在线持久接收者；每个接收者须按序回放或确认完整消息流，重启后干净排空。
- `cargo test --locked -p rs-mqtt-cli --features redb-store --test persistence` 在连接仍打开时强制终止 broker，
  覆盖 SUBACK、离线发布确认、部分 QoS 1 确认、PUBREC、PUBREL 和 QoS 2 完成后的恢复，核对顺序、DUP、报文 ID 及握手阶段。
- `store_redb::tests::offline` 覆盖逐条离线队列写入、含 `DropOld` 淘汰的条目／字节预算、
  重开后的序号连续性、过期清理、提交失败回滚、元数据／条目／旧 blob 损坏，旧单 blob 队列
  在写入与清理时的惰性迁移，以及混合丢弃与出站状态的批量提升和陈旧所有权拒绝；
  `actor::tests::offline_batch` 验证单提交重放、提交回滚与提交成功后记账的过期指标；
  离线及 retained 清理测试验证有界多批提交、未变更批次跳过提交与整批回滚。
- **保留预算回归**：`store::retained::tests` 覆盖内存后端的含旧计费、拒绝保留旧值、预算内替换与过期计费复用；
  `store_redb::retained::tests` 对应覆盖写事务内拒绝、`can_set` 读事务一致性，以及重开保留
  超预算存量而不删除。`store_redb::retained::tests::accounting` 还覆盖替换／删除与属性计费、
  旧库写盘／重开回填、损坏元数据与原始写入失效扫描、提交失败回滚及 Will 保留更新。
  `actor::tests::retained_quota` 验证 clean-start 与持久会话下 QoS 1
  PUBACK `0x97`、QoS 2 PUBREC `0x97`、PUBREL 批次拒绝保持交换挂起且不发出成功 PUBCOMP，
  以及 `0x97` 拒绝后报文 ID 复用。
- Will 发布与启动期 Will 恢复对保留配额拒绝保持容忍：跳过保留写入（计入
  `mqtt_retained_quota_rejected_total` 并记录日志），订阅者仍收到 Will；配额拒绝不会
  使 CONNECT 握手失败，也不中断兄弟 Will 记录的恢复。
- 这些检查不证明内存或自定义存储的跨接收者事务原子性、所有指令点的崩溃行为、真实文件系统写满或 SLO 级持久化吞吐。
  内置 redb 批次经有界 off-thread 边界执行；参考硬件上的延迟仍需测量。

### 相关

- [架构](../explanation/architecture.md)：存储 trait（`SessionStore`/`MessageStore`/`RetainedStore`）。
- [协议合规](../explanation/conformance.md)：ADR-0012 持久化 + 崩溃重放测试。
