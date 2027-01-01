---
title: "互操作"
lang: zh-CN
description: "Broker／Client 互操作矩阵、回归基线、外部工具验证与公网 broker 结果。"
tags:
  - docs
status: new
---

## 互操作

> 本页列出 QoS 边界、恶意报文、半包/粘包和异常断开的回归用例，
> 区分仓库内闭环测试、历史外部联调结果与尚未验证的组合。

### 0.1.0 能力矩阵

下表汇总 mqtt-rs 和 Mosquitto 的本地互操作结果。每项通过均限于所列场景。破折号表示该版本无此协议字段。

| 验证场景 | 3.1 | 3.1.1 | 5.0 | 证据 |
| --- | --- | --- | --- | --- |
| TCP、TLS、WS、WSS 双向 QoS 0/1/2 | 通过 | 通过 | 通过 | `interop_live.py`，Rust 与 Paho |
| TCP 保留消息写入与订阅回读 | 通过 | 通过 | 通过 | `interop_matrix.py`，两种发布方向 |
| 异常断线后收到 QoS 1 遗嘱 | 通过 | 通过 | 通过 | `interop_live.py`，持久会话 |
| 原 ID 重连后免订阅收到离线 QoS 2 消息 | 通过 | 通过 | 通过 | `interop_live.py`，Paho 新连接 |
| CONNACK 的 Session Present | — | 通过 | 通过 | 新会话为 0，恢复时为 1 |
| Rust 自动重连、离线发布确认与投递 | 通过 | 通过 | 通过 | `interop_reconnect`，同一客户端实例 |
| 内容类型、关联数据、重复用户属性 | — | — | 通过 | `interop_live.py`，四种传输 |
| Receive Maximum 为 1 时按 PUBACK 放行 | — | — | 通过 | `interop_matrix.py::receive_window` |
| No Local、Retain As Published、Subscription Identifier | — | — | 通过 | `interop_live.py::mqtt5_features` |
| Retain Handling 2 订阅时不投递保留消息 | — | — | 通过 | `interop_live.py::mqtt5_features` |
| 共享订阅每条消息仅投递给组内一个成员 | — | — | 通过 | `interop_live.py::mqtt5_features`，两个成员 |
| 共享订阅创建时不投递保留消息 | — | — | 通过 | `interop_live.py::mqtt5_features` |
| 重叠订阅保留各自的 No Local 与 RAP 选项 | — | — | 通过 | `interop_live.py::mqtt5_features` |
| 客户端 `$SYS` 发布被拒绝 | — | — | 通过 | `interop_live.py::mqtt5_features` |
| 客户端 PUBLISH 不能伪造 Subscription Identifier | — | — | 通过 | `interop_live.py::mqtt5_features` |
| 保留消息过期时间在投递时递减并到期删除 | — | — | 通过 | `interop_live.py::mqtt5_features` |

本地另测主题别名（`integration/aliases.rs`）、共享订阅（`test_shared_sub.py`）、ACL（`acl_file_grants_configured_operations_and_denies_others`）和双向 TLS（`test_tls.py`）。
`cargo test --locked -p rs-mqtt-broker --features redb-store --test persistence` 在 Windows 通过 22/22，覆盖数据库重开、快照前中断和 QoS 2 握手恢复。
Rust 客户端已通过 Mosquitto 的 MQTT 5 首次增强认证。故障注入范围见[持久化指南](../guides/persistence.md)。
连续 24 小时浸泡、参考硬件 SLO、远程 CI 和最终跨平台产物仍需单独验收。

### 1. CI 回归基线（仓库内闭环，每次 PR 必跑）

`cargo test --workspace` 下的跨连接/边缘用例即本基线（`.github/workflows/ci.yml` `interop-regression` job 显式再跑一次并命名）：

| 基线 | 位置 | 覆盖 |
|---|---|---|
| broker ↔ 客户端引擎 QoS 0/1/2 边界 | `crates/mqtt-broker/tests/integration.rs::client_engine_qos_boundary_roundtrip` | 订阅 QoS2 下发布 QoS0/1/2，投递 QoS=min(发,订)，各恰好 1 次（QoS2 幂等） |
| broker ↔ 客户端引擎 pub/sub 往返 | `::client_engine_pub_sub_roundtrip` | QoS1 全链路 |
| 认证档案（正确凭据通过 / 无凭据拒绝） | `::auth_file_accepts_valid_credentials`、`::auth_file_rejects_unauthenticated_connect` | v3 CONNACK `Success` / `BadUserNamePassword`；mTLS 由 `crates/mqtt-py/tests/test_tls.py`（pytest 门，4 用例）承载 |
| v5 CONNACK Receive Maximum + 属性往返 | `::v5_connack_receive_maximum_and_props_roundtrip` | v5 流控 + 属性 |
| **v5 client 引擎 ↔ broker 属性全链路保真** | `::client_engine_v5_properties_roundtrip` | `ClientConfig::protocol_version(V5)`：本 client 引擎（v5）发布携 Content-Type + User Property，经本 broker 扇出回显到订阅者，wire-format v5 属性无损 |
| 遗嘱（异常断连触发 / 正常 DISCONNECT 清除） | `::will_published_on_abnormal_close` | 遗嘱边界 |
| 离线队列重放 + 字节上限 + DropOld | `::offline_queue_*` | 持久会话离线 |
| 混沌：重连无会话丢失 / 乱序重复 ACK / 慢消费者溢出 / 接管竞争 / QoS2 恰好一次 | `::chaos_*`（5） | 异常断开、乱序、重复、慢消费者、竞争 |
| MQTT 5 重认证 | `crates/mqtt-broker/tests/integration/authentication/`（13） | CONNACK 认证方法回显、AUTH 方法／方向／顺序校验、多轮成功和拒绝、普通报文流转及重连重置；仅本地 TCP |
| MQTT 5 首次增强认证 | `crates/mqtt-broker/tests/integration/enhanced_auth/`、`crates/mqtt-client/src/engine/tests/authentication/` | 初始／挑战／最终二进制数据、客户端最终证明校验、重连新建状态、并发客户端及 QoS 1 消息；仅本地 Rust broker／client 和脚本化 TCP 对端 |
| 保留消息（订阅触发投递 / 空载荷删除） | `::retained_*` | 保留边界 |
| 会话接管（旧连接 0x8E 关闭） | `::session_takeover_closes_old_connection` | 同 client_id 竞争 |
| 恶意/畸形报文 | `cargo fuzz`（`fuzz/fuzz_targets/codec_decode.rs`）+ proptest（编解码往返等价） | 模糊 + 属性 |

仓库已配置跨连接回归用例和 `interop-regression` CI job；该 job 同时安装 Mosquitto 2.x 与
Paho，对两个 broker 运行 `examples/interop_live.py` 与 `examples/interop_matrix.py`，
因此真实跨 broker 差分覆盖在每次 PR 执行。EMQX/NanoMQ 与公网 broker 行仍为本地／手工资证。

### 2. 外部工具矩阵（WSL / 手动，附证据）

Mosquitto 2.x 与 Paho 在 CI 的 `interop-regression` job 中自动运行。EMQX、NanoMQ 与公网
broker 需要单独环境；下表对应记录不表示除已注明范围外的自动 CI 或公网服务执行。

| 我方 × 外部 | 工具 | 证据 | 状态 |
|---|---|---|---|
| 我方 broker × paho-python（TCP） | `examples/interop_paho.py::plain_roundtrip` | paho 订阅 + 发布 + 收自订阅，QoS1 往返 | ✅ WSL 实测 PASS |
| 我方 broker × paho-python（mqtts） | `examples/interop_paho.py::tls_roundtrip` | paho 用 CA 校验我方 server cert（CERT_REQUIRED）+ 发布订阅 | ✅ WSL 实测 PASS |
| Mosquitto 2.x × mqtt-rs × Paho（双向、全传输） | `interop-regression` 中的 `examples/interop_live.py` 与 `examples/interop_matrix.py` | QoS 0/1/2、MQTT 3.1/3.1.1/5.0、TCP/TLS/WS/WSS、Will、离线重放、保留删除、Receive Maximum 1、MQTT 5 拒绝 0x87、No Local、Retain As Published、Subscription Identifier、Retain Handling 2、共享订阅（含保留消息抑制）、重叠订阅 No Local／RAP 选项、保留 `$SYS` 发布拒绝、客户端 Subscription Identifier 伪造拒绝、保留消息过期 | CI `ubuntu-latest` 自动执行；本地 Mosquitto 2.0.18 + Paho 2.2.0 通过 |
| 我方 broker × mosquitto_pub/sub | `mosquitto_pub`/`_sub` 对 18883 | 本机实测：`mosquitto_pub -h 127.0.0.1 -p 18883 -t mqtt-rs/test/hello -m hello-from-mosquitto -q 0` + `mosquitto_sub -h 127.0.0.1 -p 18883 -t mqtt-rs/test/# -q 0 -C 1`，sub 收到 `hello-from-mosquitto`（2026-11-23） | ✅ 本机实测 PASS（mosquitto 2.1.4 x64） |
| Rust 客户端及 Paho × EMQX Enterprise 6.3.3 / NanoMQ 0.25.7 | `examples/interop_external.py` | 2026-12-14 本地 TCP | EMQX 8/8，NanoMQ 6/8 |
| 我方客户端 × 公网 broker | `test_public_broker.py`、`test_public_transport.py` | Windows wheel，TCP、TLS、WS、WSS | 见公网矩阵 |

2026-12-14 使用 Mosquitto 2.0.18 和 Paho Python 2.2.0 在 WSL 本地通过 26 项检查。
安装 Paho 并确保 PATH 包含 `mosquitto`、`mosquitto_pub` 和 `mosquitto_sub` 后，运行
`python3 examples/interop_matrix.py target/debug/mqtt`。脚本自动启动临时回环监听。

- MQTT 3.1、3.1.1、5.0 分别组合 QoS 0、1、2。`mqtt pub` 向 Mosquitto 发布，`mosquitto_pub` 向本项目 broker 发布。
  发布端退出后，`mosquitto_sub` 核对主题、载荷、QoS 和保留标志。`mqtt sub` 还以 MQTT 3.1.1 从 Mosquitto 回读。
- QoS 2 无需 `--wait` 即可完成握手。Mosquitto 返回 MQTT 5 拒绝码 `0x87` 时，CLI 保留原因码并以 4 退出。
- Paho 在 TCP、TLS、WS、WSS 上验证 MQTT 5 QoS 2 二进制载荷和重复用户属性，TLS 与 WSS 使用 CA 校验证书。
  TCP 另测 MQTT 3.1.1 持久会话重放、异常断开后的遗嘱和手动 PUBACK 下的 MQTT 5 Receive Maximum 1。

#### 在线双向验证

使用上述依赖及支持 WebSocket 的 Mosquitto，在仓库根目录运行以下命令。

```bash
cargo build --locked -p rs-mqtt-cli --bin mqtt
cargo build --locked -p rs-mqtt-client --example interop_peer
python3 examples/interop_live.py target/debug/mqtt target/debug/examples/interop_peer
```

Rust 客户端与 Paho 分别经 Mosquitto 和 mqtt-rs 交换请求与响应。两个 broker 均通过 MQTT 3.1、3.1.1、5.0
在 TCP、TLS、WS、WSS 上的 QoS 0、1、2 验证，共 72 次往返。双方核对主题、二进制载荷、QoS 和保留标志。
MQTT 5 另核对内容类型、关联数据和重复用户属性。每个 broker 还通过五组 TCP 检查，覆盖三个版本的遗嘱与离线 QoS 2 重放、保留消息清除和 MQTT 5 Receive Maximum 1。
MQTT 5 另验证 No Local、带 Subscription Identifier 的 Retain As Published、Retain Handling 2、
两个成员间的共享订阅分发及创建时不投递保留消息、重叠订阅 No Local／RAP 选项隔离、保留 `$SYS` 发布拒绝、客户端 Subscription Identifier 伪造拒绝，以及保留消息过期时间递减与到期删除。
Paho 观察端收到遗嘱后才发布离线消息。MQTT 5 将会话过期间隔设为 60 秒，MQTT 3.1 通过免订阅重放验证会话恢复。

#### 独立 TCP 验证

| 本地 broker | 三版本双向 QoS 0/1/2 | 3.1.1 持久会话遗嘱及离线重放 | MQTT 5 窗口为 1，PUBACK 后 5 秒内投递 | Rust 自动重连已验证版本 |
| --- | --- | --- | --- | --- |
| mqtt-rs | 通过 | 通过 | 通过 | 3.1、3.1.1、5.0 |
| Mosquitto 2.0.18 | 通过 | 通过 | 通过 | 3.1、3.1.1、5.0 |
| EMQX Enterprise 6.3.3 | 通过 | 通过 | 通过 | 3.1、3.1.1、5.0 |
| NanoMQ 0.25.7 | 通过 | 遗嘱超时，重放未执行 | 超时 | 3.1、3.1.1、5.0 |

按上文构建 `interop_peer`。在回环地址启动临时 broker，将下方端口替换为实际端口。
测试使用固定客户端 ID 创建持久会话，每轮需使用全新实例。

```bash
cargo build --locked -p rs-mqtt-client --example interop_reconnect
target/debug/examples/interop_reconnect 35951
```

要运行完整外部检查，另启动一个全新实例。

```bash
python3 examples/interop_external.py 35951 target/debug/examples
```

EMQX 与 NanoMQ 均通过三个协议版本的 QoS 0/1/2 收发、保留消息清除、Paho 订阅恢复和 Rust 自动重连。
扩展后的 Rust 自动重连示例在上述四个 broker 上合计通过 12 个版本组合。
Rust 测试在 SUBACK 后切断 TCP 转发，检查 `QueuedOffline`，再验证原客户端自动重连、发布确认及 QoS 2 投递。
NanoMQ 上，Paho 观察端等待遗嘱超时，未进入离线重放步骤。Receive Maximum 为 1 时，发送首条 PUBACK 后
5 秒内未收到第二条消息。这两项均由 Paho 直接连接 broker。

NanoMQ 0.25.7 原始报文复测确认，MQTT 3.1.1 持久会话缓存路径跳过了触发遗嘱的断开事件。
仅将 Clean Session 设为 1 即收到遗嘱。MQTT 5 发送窗口耗尽后，第二条消息留在 QoS 缓存中，
首条 PUBACK 归还配额后仍等待重发定时器，14.4998 秒后以 `DUP=1` 到达。
将窗口改为 2 时两条消息均在首条 PUBACK 前到达。原 5 秒验收条件及 6/8 结果保留。

本项目 broker 的两类报文场景均通过。`persistent_session_still_publishes_will_on_abnormal_close`
验证 MQTT 3.1.1 持久会话异常断开后仍发布遗嘱，`receive_window_drains_queued_delivery_immediately`
验证 PUBACK 释放窗口后立即投递排队的 MQTT 5 消息。遗嘱发布在连接循环结束后执行，不依赖会话缓存；
PUBACK 处理直接排空发送队列，1 秒 tick 仅作兜底。两项测试均做过变异验证：对持久会话抑制遗嘱或移除排空调用都会使其失败。

#### MQTT 5 首次增强认证

Rust 客户端在回环地址通过 Mosquitto 2.0.18 的 `mirror` 交互。`interop_auth` 核对逆序二进制挑战，
发送上游测试向量，检查最终认证数据为空，并要求同时收到 QoS 1 消息和 PUBACK。
该测试算法仅验证首次认证。已建立连接的重认证有本地回归覆盖。

在 Linux 安装 Mosquitto 2.0.18 及其开发头文件，将 `MOSQ_SRC` 指向同版本上游源码目录。
在 mqtt-rs 仓库根目录运行以下命令。

```bash
fixture=$(mktemp -d)
cc -shared -fPIC "$MOSQ_SRC/test/broker/c/auth_plugin_extended_multiple.c" -o "$fixture/mirror.so"
printf 'topic readwrite interop/auth\n' > "$fixture/acl"
printf 'listener 35953 127.0.0.1\nallow_anonymous true\nplugin %s/mirror.so\nacl_file %s/acl\n' \
    "$fixture" "$fixture" > "$fixture/broker.conf"
mosquitto -v -c "$fixture/broker.conf"
```

在另一终端运行 `cargo run --locked -p rs-mqtt-client --example interop_auth -- 35953`，完成后停止临时 broker。
该测试配置仅用于回环地址。

#### 公网矩阵

公网验证由 `crates/mqtt-py/tests/test_public_broker.py`（TCP）与 `test_public_transport.py`
（TLS、WS、WSS）覆盖：

```bash
MQTT_PUBLIC_TESTS=1 python -m pytest crates/mqtt-py/tests/test_public_broker.py \
    crates/mqtt-py/tests/test_public_transport.py
```

2026-12-14 在 Windows 单次运行中通过 72/72，耗时 414.22 秒。每个端点组合三个协议版本和同步、异步客户端，每项双向校验 QoS 0/1/2。
两端均收到 CONNACK 后才订阅，连接等待上限为 30 秒。

| Broker | TCP | TLS | WS | WSS |
| --- | --- | --- | --- | --- |
| `test.mosquitto.org` | 1883 | 8886 | 8080 | 8081 `/mqtt` |
| `broker.hivemq.com` | 1883 | 8883 | 8000 `/mqtt` | 8884 `/mqtt` |
| `broker.emqx.io` | 1883 | 8883 | 8083 `/mqtt` | 8084 `/mqtt` |

`MQTT_PUBLIC_BROKERS` 和 `MQTT_PUBLIC_TRANSPORTS` 分别用逗号分隔的 URI 替换 TCP 和其他传输列表。
Mosquitto 的 8886 使用公共 CA，8883 需经 `tls_set` 提供运营方 CA。

未配置自定义 CA 时，出站 TLS 使用 `webpki-roots` 内置 Mozilla 根证书校验公网 broker。自定义 `ca_pem`
整体替换该信任库，空 `ca_pem` 仍按配置错误拒绝，证书校验从未关闭。
`client_without_ca_trusts_bundled_public_roots` 固定默认信任库非空。

### 3. 回归纪律

- 新增跨连接/边缘语义时，同 PR 补充闭环集成测试并更新本表。
- 协议行为以 OASIS 规范为准；文档与参考实现出现差异时核对源码并记录 ADR，不以外部工具行为替代规范裁定。
- 模糊/属性/混沌是「恶意报文 + 半包/粘包 + 异常断开」的持续防线；本地连续 fuzz 使用 `scripts/longrun.py`，见[协议合规映射](conformance.md)。
