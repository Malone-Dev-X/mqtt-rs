---
title: "性能报告"
lang: zh-CN
description: "历史本机实测数据、指标定义、SLO 目标与未验证条件。"
tags:
  - docs
status: new
---

## 性能报告

!!! note "历史本机实测"
    本报告数字为所标日期的**本机实测**，附复现命令；参考硬件 SLO 在本环境**未验证**。

### 关键指标（数学化定义）

先定义一次验收的量化项：

$$
\text{throughput} = \frac{\text{published}}{\text{duration}}
$$

其中 `duration` 为时间窗口。多路负载下扇出差异被放大：

$$
\text{expected\_delivered} = \text{published} \times \text{fanout}
$$

（更多压测命令与参数说明见[压测与性能门禁](benchmarks.md)。）

### 环境

- 主机：单开发机（Windows，非参考硬件 8C/16G）
- 构建：`cargo build`（debug profile，含 `-C debug-assertions`）
- broker：`mqtt broker`（本仓库构建）
- 依赖：tokio multi-thread runtime（每个客户端独立线程运行时）

### 复现命令

```bash
cargo build -p rs-mqtt-cli
# 终端 1：
./target/debug/mqtt.exe broker --listen mqtt://127.0.0.1:18845 -q
# 终端 2：
./target/debug/mqtt.exe bench -u mqtt://127.0.0.1:18845 \
  --connections 5 --rate 500 --duration 3 --qos 1 --payload-size 1024 --fanout 5
```

随机流门（`--generate`：每条消息随机 topic + 随机载荷，避免确定性缓存/去重干扰）：

```bash
./target/debug/mqtt.exe bench -u mqtt://127.0.0.1:18845 --generate \
  --rate 500 --duration 3 --qos 1
# 报告 payload 行标注：payload:       1024 bytes (random)
```

### 实测原始输出（debug，2026-12-25）

```text
== bench report ==
connections:   5
subscribers:   5 (actual: 5)
fanout:        5
qos:           1
payload:       1024 bytes
rate/target:   500/s
duration:      3s

published:     1495
delivered:     7475  (100.0% of 7475 expected)
dropped:       0
throughput:    498.3 msg/s
latency samples: 1495/1495
p50 latency:   0.08 ms
p99 latency:   0.26 ms
rss:           unavailable
rss (broker WorkingSet64): idle 15,794,176 B（PID 47712，2026-12-25），after-bench 20,553,728 B（PID 47712）
```

### 解读

- 目标速率 500/s × 3s = 1500，实际 published 1495（≈ 达成，末秒边界损失 5 条）。
- delivered 7475 = 1495 × 5（fanout），**无丢弃**（dropped 0），QoS1 扇出完整；报告标注 expected 的 100.0%。
- 本次 p99 样本 0.26 ms 计时至发布端 `publish()` 返回，无法据此推断 PUBACK 往返耗时。
- 本数字为 **debug 构建 + 单开发机 + 5 连接**，**不可外推**到 release/8C16G SLO。

### 持久会话发布确认耗时

2026-12-25 在 WSL2 回环（原生 Linux 文件系统）使用启用 redb 的 release broker、MQTT 3.1.1、一个持久发布端和一个离线持久订阅端。
每轮新建数据库，串行发送 128 条 1024 字节载荷。从发送 PUBLISH 开始计时，QoS 1 计至 PUBACK，
QoS 2 计至 PUBCOMP。QoS 1 两轮 p99 分别为 4.023 和 4.328 ms，QoS 2 分别为 3.805 和 4.689 ms。
每轮重启后订阅端恢复会话，按顺序收齐 128 条载荷。回放耗时单独排除。每次仅一条消息在途，结果仅反映串行确认延迟。

在 Linux 上复跑时，请在待测文件系统上指定一个尚不存在的输出目录（2026-12-25 实测使用 WSL2 原生 Linux 文件系统的 `/tmp`）。

```bash
cargo build --locked --release -p rs-mqtt-cli --features redb-store
python3 scripts/persistent_ack.py --cli target/release/mqtt --output /tmp/ack-run
```

脚本复制二进制，在四轮测量（QoS 1、2、2、1）前后核对 SHA-256，每轮的 `samples.json` 保存原始纳秒样本。
脚本核对 Session Present、回放顺序和协议确认，再次重启后检查收到 PINGRESP 前是否出现额外投递。
仅当 `result.json` 的 `status` 为 `passed` 时，四轮检查才全部通过。延迟和串行速率供分析，未设置硬件相关阈值。

`--subscribers N` 与 `--online-subscribers N` 为每轮增加 N 个离线持久接收者和 N 个发布期间保持连接的持久接收者。
每个离线接收者须在重启后按序回放全部 128 条载荷，每个在线接收者须确认完整消息流，
且所有持久会话须干净排空、无额外投递。

#### 有界并发确认

`scripts/persistent_ack.py --in-flight N` 在同一个 redb broker 上让最多 N 条发布同时处理，而非单条在途。
四轮 QoS 1、2、2、1 各自仍对全部 128 条 1024 字节载荷计至最终 PUBACK 或 PUBCOMP，再重启确认按序回放。
2026-12-25 在 WSL2 回环原生文件系统以 release 构建运行，持续速率如下：

| 在途数 | QoS 1 | QoS 2 |
| --- | --- | --- |
| 1（串行） | 501–531 msg/s | 469–543 msg/s |
| 4 | 424–431 | 418–422 |
| 8 | 463–510 | 461–477 |
| 16 | 483–529 | 441–486 |

所有窗口大致保持在 418–543 msg/s；本次运行中更深的窗口未提升持续速率，表明在 1 KiB 下持久写入路径而非发布者流水化是主要限制。
以上为回环相对测量，不构成参考硬件 SLO 通过。

```bash
python3 scripts/persistent_ack.py --cli target/release/mqtt --output /tmp/ack-run --in-flight 16
```

### SLO 达成状态

| SLO 指标 | 目标（8C/16G, 1KiB） | 本环境 | 状态 |
|---|---|---|---|
| 并发连接 ≥ 50,000 稳定 30 min | 50k × 30min | 实测 5–20 连接（debug） | **未验证**（无参考硬件） |
| QoS0 吞吐 ≥ 100,000 msg/s | 100k | 本机实测：`target/release/mqtt.exe bench -u mqtt://127.0.0.1:18845 --connections 20 --subscribers 20 --fanout 20 --rate 25000 --duration 5 --qos 0 --payload-size 1024`（release 构建，2026-12-25，显式记录 20 个订阅者拓扑）：published 124,980、throughput **24,996.0 msg/s**、20 个订阅副本 delivered 1,288,007（published × 20 = 2,499,600 expected 的 51.5%）、dropped 0；当前 CLI 省略 `--fanout` 或令其等于 `--subscribers` 时使用同一期望，单独指定 `--fanout 1` 则选择一个订阅者并按 `published × 1` 计算 | **未达 SLO**（本机边界，需按下方 release 构建提示在参考硬件复现） |
| QoS1 端到端 ≥ 20,000 msg/s，P99 ≤ 50ms @ 10k | 20k / 50ms | 发布端 p99 0.26ms（2026-12-25 debug 实测，非端到端）；本次 release 的 QoS0 本机实测 24,996.0 msg/s 也不构成 QoS1 端到端 SLO 测量 | **未验证**（需参考硬件复现） |
| 24h 浸泡 RSS 漂移 < 5%，fd 泄漏 = 0 | — | 未运行 24h | **未验证** |

!!! warning "SLO 达成注意（验证纪律）"

    以上 SLO 达成须在参考硬件（8C/16G）release 构建下复现；本环境无该硬件，因此标注「未验证」。
    当前 release 优化设置以根 `Cargo.toml` 的 `[profile.release]` 为准；复现命令见下文。

### release 构建复现与参考硬件对比矩阵

`scripts/benchmark_matrix.py` 使用同一个 `mqtt bench` 负载生成器驱动
`mqtt-rs`、Mosquitto 与 NanoMQ（端口分别为 `18845`、`18846`、`18847`），
默认矩阵如下：

| 用例 | 连接数 | 订阅者 | 速率 | 时长 | QoS | 证据 |
|---|---|---|---|---|---|---|
| `qos0-slo` | 20 | 1 | 100000/秒 | 10 秒 | 0 | `delivered` 对比 `published × subscribers` |
| `connections-50k` | 50000 | 0 | 保持连接 | 1800 秒 | 0 | `verified_connections`、`held_seconds` |
| `qos1-e2e` | 1000 | 1 | 10000/秒 | 60 秒 | 1 | `--e2e`、`pubacks`、`e2e p99 latency` |
| `qos1-throughput` | 1000 | 1 | 50000/秒 | 60 秒 | 1 | `--e2e`、`pubacks`、`e2e p99 latency` |
| `soak-24h` | 1000 | 1 | 10000/秒 | 86400 秒 | 1 | `--e2e`、持续采样与计数 |

在 8C/16G 参考主机运行前：

- 构建 release CLI（`cargo build --release --locked -p rs-mqtt-cli`）；对比全部
  三个目标时另行安装 Mosquitto 与 NanoMQ。
- 使用 8 个逻辑 CPU 核心与 16 GiB 内存，不运行竞争负载；Linux 上把
  `ulimit -n` 提高到至少 100,010（面向 50,000 客户端用例），确认本地端口空闲，
  并记录内核/CPU/内存、git 提交、可执行文件 SHA-256 与 broker 版本。
- broker 与负载生成器位于同一主机并通过回环通信；保持 `18845`、`18846`、
  `18847` 空闲，harness 会按目标绑定对应端口。

```bash
cargo build --release --locked -p rs-mqtt-cli
uv run --no-project python scripts/benchmark_matrix.py --list
uv run --no-project python scripts/benchmark_matrix.py --dry-run
uv run --no-project python scripts/benchmark_matrix.py --run \
  --target mqtt-rs --case all --mqtt target/release/mqtt \
  --output target/reference-bench/8c16g
# 全部目标还需 PATH 中提供 mosquitto 与 nanomq：
uv run --no-project python scripts/benchmark_matrix.py --run \
  --target all --case all --mqtt target/release/mqtt \
  --output target/reference-bench/8c16g-all
```

`--dry-run` 只打印生成的 broker 配置、启动命令、共享 bench 命令与指标定义，
不会启动 broker。`--run` 按目标/用例在输出根目录下写入 `result.json`、
`broker.log`、`bench.stdout.log`、`bench.stderr.log`、`metrics.jsonl`，并在顶部
写入 `environment.json`、`manifest.json` 与 `summary.json`。Linux 上采样线程
记录 broker RSS 与打开描述符数；其他平台这些字段为 `null`，不能当作资源泄漏结果。

`connections-50k` 建立 50,000 个发布连接，在全部 CONNACK 完成后同步并保持
1800 秒，输出 `verified_connections` 与 `held_seconds`。QoS1 用例启用 `--e2e`：
载荷内嵌同主机发送时间戳，由订阅端报告接收端观测到的 `e2e p50/p99 latency`；
发布侧的 `p50/p99 latency` 仍是 publish 调用耗时，不是端到端结论。`pubacks`
统计 QoS1 PUBACK 完成数并与 `delivered` 校验。`--e2e` 要求 `--qos 1`、
`--processes 1` 且载荷至少 8 字节。`--smoke` 会缩放全部用例仅用于真实 broker
的 harness 快速自检，smoke 数字不是参考硬件结果。

参考硬件的实测结果在该 8C/16G 主机运行矩阵前仍为**未验证**；CodSpeed CPU
simulation 结果不构成端到端或浸泡证据。报告结论前检查 `summary.json` 是否出现
`status: "failed"` 或证据检查失败。
