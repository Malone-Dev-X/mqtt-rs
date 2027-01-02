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
  使重启后的离线新消息在发布方收到确认前落盘。
- **离线消息**：由 `MessageStore` 持有，每条消息在发送 PUBLISH 前转入出站交换。重放遵循对端接收窗口，
  尚未交接的消息继续留在存储中。持久订阅者在线时的 QoS 1／2 投递也先进入该队列，再确认发布方，
  避免断开／接管丢弃等待消息；`offline_queue_max_entries/bytes` 上限及溢出策略在线时同样生效。
- **retained 订阅投递**：保持 retained 顺序、过期过滤、按接收方的超限丢弃、Retain Handling 与 SUBACK 顺序。
- **入站 QoS1／QoS2**：QoS1 入站日志写入与清除在 PUBACK 前提交；QoS2 先落盘后 PUBREC，收到 PUBREL 时
  投递一次，投递、保留更新、接收者队列与入站清理一起提交后才发送 PUBCOMP。QoS 1 PUBLISH 复用待
  PUBREL 的入站 QoS 2 编号时原记录保持不变：MQTT 5 返回 PUBACK `0x91`（报文标识符已占用），
  MQTT 3.1.1 关闭连接。
- **出站**：保存原 PUBLISH、握手阶段和发送序号；收到成功 PUBREC 后先保存等待 PUBCOMP 的阶段再发 PUBREL。
  恢复沿用原编号，等待 PUBCOMP 时重发 PUBREL，否则以 DUP=1 重发 PUBLISH；存储保留完整主题、不保存连接别名。
  重放遵守新连接窗口，编号回绕后仍按原发送顺序恢复，超过通道／窗口容量的记录继续保留；PUBREL 不消耗
  PUBLISH 配额。Clean Start 与会话过期清除两个方向的交换状态。
- **会话保留**：MQTT 5 Clean Start 只重置旧会话，新会话断线保留由 Session Expiry Interval 决定；
  MQTT 3 仍按 Clean Session 处理。
- **延迟遗嘱**：保留消息、持久接收者队列、通知 outbox 与遗嘱删除联合提交；会话代次防止旧路由投向新会话。
  会话删除原子清理元数据、交换、离线队列与持久唤醒通知。`will_outbox_max_entries`／`will_outbox_max_bytes`
  限制通知预算；持久唤醒按会话合并，非持久通知绑定原连接与启动代次。非持久通知先提交删除再向通道尝试一次，
  之后崩溃可能丢失该投递，不提供端到端恰好一次保证。
- **Message Expiry**：后台 `sweep_once` 清理过期离线／保留消息并计数 `mqtt_{offline,retained}_expired_purged_total`。
  删除会话时持有同 client-ID 准入锁，跳过活跃／清理中实例并重新检查期限；retained 删除在写事务内重新检查期限，
  保留初次扫描后提交的新值。期限以墙钟毫秒写盘、以单调时间在进程内计时；停机时间计入过期，主机墙钟变化
  会影响重启时重建的期限。
- **失败传播**：存储方法返回 `StoreResult`，区分记录不存在、后端失败与记录损坏；读取或提交失败会阻止依赖的
  确认或发送。首次订阅的 retained 投递进入完整动作执行器，保留属性、QoS 和 RETAIN=1。
- **保留消息预算**：`retained_max_entries`／`retained_max_bytes` 限制保留主题总数与计费字节数（0 = 不限；
  默认 10 000 条／64 MiB）。计费 = UTF-8 主题 + 载荷 + 编码后属性。超限时 RETAIN=1 的 PUBLISH 被拒绝：
  QoS 1 返回 PUBACK `0x97`，QoS 2 返回 PUBREC `0x97`，已有保留值保持不变。

#### 内置 redb 行为

`shared_with_backend` 选择 redb 且三个存储句柄均未被替换时，内置后端遵循持久化阶段契约：一个动作阶段的
保留消息更新、持久／离线接收者队列写入及交换记录在同一事务中提交，之后才发送依赖的 PUBACK／PUBREC／
PUBCOMP。单个接收者队列配额拒绝只丢弃该接收者；必需保留配额拒绝回滚整个阶段，Will 仅跳过保留写入。
内存存储与自定义或已替换句柄保持逐调用顺序语义；批次边界存储错误以 `operation="publication_batch"`
计一次 `mqtt_store_errors_total`。

内置 redb 存储保持增量且受界：

- retained 配额读取事务内条目／计费字节元数据；缺少元数据时在打开或首次写入时扫描回填，直接写保留表会使
  其失效，`matching`/`list` 仍校验全部记录。借用记录校验只为返回消息复制 payload 字节。
- 每条离线消息单独成行，并在每个 client 的元数据中维护下一序号、条目数与计费字节数；入队、提升与过期清理
  只改动相关条目，旧单 blob 队列仍可读取并在写入或清理时惰性迁移。
- 离线重放按当前发送窗口（最多 64 条队首消息）快照，在发送 PUBLISH 前将过期／超限丢弃与提升的出站交换
  一同提交，并在提交后才累加过期／超限计数。过期清理每个事务最多处理 64 条过期 retained 消息或离线
  client 队列，未变更批次跳过提交。
- 多过滤器 SUBSCRIBE 在 retained 投递前只快照一次路由集合；retained 投递每个动作批次最多处理 64 条匹配消息，
  在发送该批 PUBLISH 前提交对应出站交换。清理某 client 的入站／出站记录及恢复的超限出站记录每次调用只使用
  一个事务，无记录清理时不提交。
- 候选在写事务内重新检查，保留初次扫描后提交的替换与队列更新；提交失败回滚整批。借用切片值包装器保持旧
  `Vec<u8>` 类型名与磁盘编码，既有数据库仍兼容，存储 trait 与公共 API 不变。

### 3. 客户端本地持久化

客户端本地存储与 broker redb 相互独立。Rust 使用
`ClientConfig::persistence_path(path)`，Python 在 `pyrs_mqtt.Client`/`AsyncClient`
上使用 `persistence_path`（与 `clean_start` 同为仅关键字参数）。

- 存储文件带版本与校验和，通过原子替换写入。保存已确认订阅（完整选项）、离线发布、
  带报文 ID／阶段／顺序的出站 QoS 1／2 交换、入站 QoS 2 交换，以及配置客户端 ID 为空时
  MQTT 5 返回的 Assigned Client Identifier。重连与重启复用该分配身份，使
  `clean_start=false` 时能够恢复 broker 会话。
- 重启后未确认／排队发布按原顺序重放，已在接收端报告中完成的交换从磁盘清除。
  CONNACK 表示 broker 没有会话（`session_present=false`）时，持久化出站交换在一次检查点中
  按原顺序移回离线队列头部并清除陈旧入站交换，使超出新发送窗口的已接受消息仍可跨重启保留；
  已保存订阅自动重新订阅。broker 保留会话时直接恢复交换，不重复订阅。
- 文件绑定客户端 ID、broker URI、用户名与协议版本。损坏文件、其他身份配置或同一路径
  并发占用会在网络访问前失败且不改写原文件；`clean_start=true` 清除已保存状态（包括已记忆的
  分配客户端 ID）；文件不保存密码。打开存储期间持有同目录 `<path>.lock` 文件的 OS 咨询锁，客户端生命周期内
  有效，因此其他进程使用同一路径会以 `WouldBlock` 失败；关闭或进程崩溃后锁自动释放。
  锁文件保留在磁盘上，不会主动删除。
- 写入使用同目录临时文件、`sync_all` 与原子重命名。进程在重命名前崩溃保留上一份已提交
  文件，重命名后崩溃保留新文件；下次打开在持有独占锁后清理残留的 `<path>.tmp-*` 文件。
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

- `redb_stores_survive_restart`、`tests/persistence.rs` 与 CLI
  `cargo test --locked -p rs-mqtt-cli --features redb-store --test persistence` 通过写入、中止／强杀或重开
  broker，核对会话、retained 值、离线队列、QoS 1／2 握手阶段、顺序、DUP 与清理；Linux 下的
  `scripts/persistent_ack.py --subscribers N`／`--online-subscribers N` 覆盖多接收者确认与重放探针。
- `store_redb::tests` 在会话、离线、出站、入站与 retained 表注入 `StorageFull` 写入、损坏记录和提交失败，
  验证回滚与重开。`store_redb::tests::{offline, exchanges}`、`store_redb::retained::tests` 与
  `actor::tests::{publish_batch, subscribe_batch, offline_batch, retained_quota, packet_size::redb}`
  覆盖增量元数据、旧数据惰性迁移、发布／投递／过期／清理单提交批次、未变更批次跳过、重检竞态与配额拒绝；
  `actor::tests::lifecycle_races` 覆盖陈旧过期／替换竞态，`message_expiry_background_purge` 覆盖扫描指标。
  客户端持久化测试覆盖跨进程锁互斥、同步／重命名前进程中止保留旧文件、重命名后中止保留新文件、
  残留临时文件清理与崩溃后锁释放（`open_enforces_exclusive_lock_across_processes`、
  `process_crash_at_write_stages_preserves_atomic_state_and_releases_lock`）。分配客户端 ID 的
  往返、Clean Start 清除、失败回滚与旧格式迁移由
  `assigned_client_id_round_trips_and_rolls_back_on_save_failure`、
  `legacy_v2_store_loads_without_assigned_id_and_migrates`、
  `persisted_assigned_client_identifier_is_reused_after_restart` 与
  `clean_start_clears_persisted_assigned_client_identifier` 覆盖。
- 兼容性：旧 PUBLISH-only 交换仍可读取，但无法恢复缺失的阶段／顺序；旧单 blob 离线队列惰性迁移；
  缺少主体的旧会话不恢复，非空旧 `queued_outbound` 需显式迁移；较早格式的客户端本地存储可无分配
  ID 读取，并在打开时重写为当前格式；未配置 `persistence_path` 时客户端重连状态仅保留在内存。
- 限制：这些检查不证明内存／自定义存储的跨接收者事务原子性、所有崩溃指令点、真实文件系统写满或 SLO 级
  持久化吞吐；内置 redb 批次经有界 off-thread 边界执行，参考硬件上的延迟仍需测量。

### 相关

- [架构](../explanation/architecture.md)：存储 trait（`SessionStore`/`MessageStore`/`RetainedStore`）。
- [协议合规](../explanation/conformance.md)：ADR-0012 持久化 + 崩溃重放测试。
