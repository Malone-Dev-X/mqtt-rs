---
title: "基准测试"
lang: zh-CN
description: "使用 mqtt bench、多进程压测、CodSpeed／Divan 微基准与 pytest-codspeed 测量吞吐与延迟。"
tags:
  - docs
status: new
---

## 基准测试

目标：度量吞吐/延迟，验证路由与编解码热路径未回退。报告数字须注明实测环境，
参考硬件 SLO 明确标注「未验证」，不伪造。

### 1. 简单压测（`bench`）

```bash
cargo build -p rs-mqtt-cli
./target/debug/mqtt broker --listen mqtt://127.0.0.1:18845 -q &   # 终端 1

./target/debug/mqtt bench -u mqtt://127.0.0.1:18845 \
  --connections 5 --rate 500 --duration 3 --qos 1 --payload-size 1024 --fanout 5
```

关键参数：`--connections`（发布连接数）、`--rate`（条/秒）、`--duration`（秒）、`--qos`、
`--payload-size`、`--subscribers`（订阅连接数）、`--fanout`（每条发布的投递目标数）。
每个订阅者都会收到每条发布，因此有效 fanout 等于有效订阅者数：正的 `--subscribers` 优先；
否则正的 `--fanout` 作为订阅者数；否则订阅者默认等于 `connections`。期望投递为
`published × 订阅者数`。若同时指定不等的正 `--subscribers` 与 `--fanout`，命令会在连接或
派发 worker 前以退出码 2 拒绝。

每个工作进程等齐首次 SUBACK 后再连接发布者。固定主题模式下，进程 0 使用 `bench/x`，
其余进程使用 `bench/w{worker}/x`。每个进程均分自己的 `--rate`，余数按连接顺序每秒各分一条。
份额为零的连接保持空闲。首条消息在一个发送周期后到期，只统计截止时间前的发送机会。

每个发布任务按分配到的发送速率设置唤醒周期，最短周期为 500 微秒。
低速连接在发送间隔内休眠，应发条数按实际经过时间计算。延误后每次唤醒最多发送该连接
20 毫秒的配额，向上取整到整条消息。追赶时按至少半个周期安排下一次唤醒，最短间隔为 500 微秒。
未发配额保留至原截止时间。

每个发布者从连接确认后开始计算 `--duration`。同一工作进程的最后一个发布者结束后，
所有订阅者共享两秒排空时间，继续接收在途消息。工作进程随后停止剩余订阅任务，再记录最终计数。

报告（debug 实测样例）：

```text
connections: 5    fanout: 5    qos: 1    payload: 1024 bytes
rate/target: 500/s   duration: 3s
published: 1498   delivered: 7490   dropped: 0
throughput: 499.3 msg/s   p50: 0.09 ms   p99: 0.27 ms
```

- 用原始计数比较 `delivered` 和 `published × 订阅者数`。报告中的百分比仅保留一位小数。
  `dropped` 统计发布调用失败次数，仅凭该值为零无法确认每条 QoS 0 消息均已送达。
- p99 统计成功的 `publish()` 调用耗时，计时在等待确认或订阅端投递之前结束。
- 本数字是 **debug + 单开发机 + 5 连接**，不可外推到 release / 8C16G SLO。

??? note "参数速查（可折叠）"

    - `--connections`（发布连接数）、`--rate`（条/秒）、`--duration`（秒）、`--qos`、
      `--payload-size`、`--subscribers`（订阅连接数）、`--fanout`（每条发布的投递目标数；
      有效 fanout 恒等于有效订阅者数；若与 `--subscribers` 同时显式指定则必须相等）。

### 2.–3. 压测模式（随机流 / 多进程，Content Tabs 分组）

> 两种实用模式，按目的切换：随机流突破确定性缓存/去重干扰；多进程真实跨进程并发。

=== "随机流门（`--generate`）"

    每条消息随机 topic + 随机载荷（`Xorshift` PRNG，零依赖），避免确定性缓存/去重干扰：

    ```bash
    ./target/debug/mqtt bench -u mqtt://127.0.0.1:18845 --generate \
      --rate 500 --duration 3 --qos 1
    # 报告 payload 行标注：payload: 1024 bytes (random)
    ```

=== "多进程模式（`--processes N`）"

    父进程 spawn N 个子进程（各 `--processes 1`）合并报告——多发布者并发、跨连接扇出真实：

    ```bash
    ./target/debug/mqtt bench -u mqtt://127.0.0.1:18845 --connections 5 \
      --rate 500 --duration 3 --qos 1 --fanout 5 --processes 2
    # 合并报告含 `bench merged (multi-process)`、`processes: 2`、`published_total:`
    ```

### 4. CodSpeed 基准（`codspeed`）

确定性 CPU 微基准由 CodSpeed 以 simulation 模式度量，结果稳定且可按函数归因。
网络 I/O、系统调用、磁盘写入和 wall-clock 浸泡行为继续由下面的手工诊断承担。

#### Rust（Divan 兼容层）

Rust 基准在各 crate 的 `benches/` 下使用 `codspeed-divan-compat` 提供的 `divan`：

- `crates/mqtt-codec/benches/codec.rs`：1 KiB payload + User Property 的 PUBLISH V5
  编码、解码和编码长度预检。
- `crates/mqtt-router/benches/router.rs`：1000 × 3 条订阅匹配，以及 64 组 × 4 成员
  共享订阅轮询选择。
- `crates/mqtt-broker/benches/retained.rs`：1000 条记录的内存 retained store
  匹配（`none`/`exact`/`wildcard`/`all`）和准入检查。
- `crates/mqtt-session/benches/session.rs`：3 协议版本 × 3 QoS × 2 个属性较重变体
  （`variant2`/`variant3`）× `validate_outbound`/`can_accept`/完整发送/ACK `cycle`，
  共 54 个身份。变体 3 的 QoS1/2 排在阻塞消息之后并计入 ACK 释放；QoS0 直接发送。

基准文件使用 `harness = false`；输入在计时闭包外构造，结果被消费或返回。本地构建运行：

```bash
cargo codspeed build
cargo codspeed run
```

#### Python（`pytest-codspeed`）

可选 `benchmark` extra 添加 `pytest-codspeed`，不改变功能测试的 `test` extra 或默认
`testpaths`。`crates/mqtt-py/benchmarks/` 套件只测绑定层 CPU 路径
（`pyrs_mqtt.Message` 构造、属性转换、`bytes()` 复制和属性访问），不启动 broker 或网络：

```bash
uv pip install --python <venv-python> -r crates/mqtt-py/pyproject.toml --extra benchmark
<codspeed-env-python> -m pytest crates/mqtt-py/benchmarks --codspeed
```

运行基准前先构建并安装 wheel；wheel 构建见[发布指南](../guides/releasing.md)，Python 用法见
`crates/mqtt-py/README.md`。

#### CI 与手工诊断

`.github/workflows/codspeed.yml` 通过 `CodSpeedHQ/action@v5` 运行 Rust/Python
simulation 任务；`ci.yml` 不再运行旧 `perf_gate` 示例。本地没有配置 Git 远端时，
CodSpeed CLI 运行会写入 local-runs 项目，而不是仓库面板。

以下 Rust 优先工具仍是手工诊断，不属于 CodSpeed 基准：

- `mqtt bench`（简单/随机/多进程/接收端时间戳 `--e2e` 负载，输出吞吐和 p50/p99）、
  `scripts/bench-regress.ps1`、`scripts/persistent_ack.py` 与可重复的 8C/16G 对比
  harness `scripts/benchmark_matrix.py`（mqtt-rs/Mosquitto/NanoMQ 的 50k 连接、QoS1
  端到端与 24h 浸泡）：网络负载/SLO 观测。
- `cargo run --release -p rs-mqtt-broker --example soak`：纯引擎浸泡不变量
  （无泄漏、会话状态有界），保持 100k 消息 × 400 订阅者。
- `crates/mqtt-broker/examples/retained_perf.rs`：redb 磁盘观测。
- `crates/mqtt-broker/examples/offline_perf.rs`：redb 离线队列入队／重放观测。
- `crates/mqtt-session/examples/outbound_perf.rs`：完整 108 组 walltime 矩阵。

#### retained 存储观测

使用现有 redb feature 构建不增加依赖的专项负载：

```bash
cargo build --release --locked -p rs-mqtt-broker --features redb-store --example retained_perf
target/release/examples/retained_perf 1000 16384 100
```

位置参数依次为记录数、payload 字节数和每项操作轮数，默认 1000、16384、30。
输出无匹配、精确、通配、全匹配查询及无限额配额准入检查。
打开数据库和填充数据单独计入 `preparation_ns`；操作输出 `ns_per_op` 是平均
walltime，不是 P99。每种负载至少运行三次，报告中位数和范围；覆盖
0/1/1000/10000 条记录以及空、小、大 payload。

可选第四参数为一次性专用数据库路径，退出后保留。已有文件不重新填充，
同一文件必须使用相同的记录数、payload 和属性模式。第五参数 `properties`
启用 content type 属性，默认 `empty`。不得使用应用数据库。
交替比较候选与对照时复用同一份已准备数据库；记录执行顺序、CPU 亲和性及
未解释的离散程度，不以单次有利结果宣称提升。

配额允许/拒绝、替换和删除另有手动内存后端观测测试，覆盖空/非空属性和
1/1000 条记录。准备及删除后的恢复操作不计时；替换包含消息克隆成本。
当前 redb 配额检查读取事务性 `retained_usage` 元数据，不再逐条扫描保留记录；
旧库在打开或首次写入时回填，内部原始保留表写入会使其失效；`matching`/`list`
仍完整扫描记录。这不是磁盘持久化延迟，也不设置计时门限：

```bash
cargo test --release --locked -p rs-mqtt-broker --features redb-store retained_quota_walltime_workloads -- --ignored --nocapture
```

这些手工负载补充而不替代 CodSpeed Rust retained 基准和正确性测试。
不需要认证或提升权限。

#### 离线队列观测

使用现有 redb feature 构建无额外依赖的离线填充／重放负载：

```bash
cargo build --release --locked -p rs-mqtt-broker --features redb-store --example offline_perf
target/release/examples/offline_perf 1000 1024 1
```

位置参数依次为每轮队列条目数、payload 字节数和轮数，默认 1000、1024、1。
每轮从空队列填充并使用 `next_offline`/`promote_offline` 逐条排空；输出包含
`open_ns`、平均 `offline.fill ns_per_op` 与 `offline.replay ns_per_op`，轮间清理
不计入入队／重放计时。至少运行三次，保持 payload／主题一致，且不得使用应用数据库。
内置 redb 后端保存每 client 队列元数据与逐条记录，不再重写整个队列 blob；
旧单 blob 队列在下次写入或清理时惰性迁移。该负载是手工 walltime 诊断，
不是磁盘持久化延迟或计时门限。

#### Session 出站观测

```bash
cargo build --release --locked -p rs-mqtt-session --example outbound_perf
target/release/examples/outbound_perf 1000000
```

可选正整数参数为每组迭代次数，默认 100000。固定 108 组矩阵覆盖三协议、
三种 QoS、四种消息变体，以及公共 `validate`/`accept` 预检和完整发送/确认
`cycle`。变体包含 0/1 KiB/64 KiB payload、0/1/16 个用户属性、短/长 topic
及 MQTT 5 别名。变体 3 令 QoS1/2 排在阻塞消息之后并计入 ACK 释放；QoS0 直接发送。

准备与 1000 次预热循环不计时。计时周期包含克隆、动作断言、析构和 ACK 处理，
不包含网络 I/O 或持久化写入。每行输出总 `ns` 与 `iterations`，相除得到平均
walltime，不是 P99。保持测量源码、编译设置、迭代数和 CPU 亲和性一致，
至少五次交替运行基线/候选并报告原始值、中位数及范围。短负载应延长后再解释
差异；未修改的公共预检组作为回退对照。

### 5. SLO 达成（诚实标注）

| SLO 指标 | 目标（8C/16G, 1KiB） | 本环境 | 状态 |
|---|---|---|---|
| 并发连接 ≥ 50,000 稳定 30min | 50k×30min | 5–20 连接（debug） | 未验证（无参考硬件） |
| QoS0 吞吐 ≥ 100,000 msg/s | 100k | ~10.5k msg/s（release 单机） | 未达 SLO（本机边界） |
| 24h 浸泡 RSS<5% / fd=0 | — | 未运行 | 未验证 |

!!! tip "完整数据与复现"
    完整数字、环境与复现命令见[性能报告](report.md)。

### 相关

- [性能报告](report.md)：环境、复现命令、SLO 表。
- [协议合规](../explanation/conformance.md)：多进程压测门禁与尚未验证的 SLO。
