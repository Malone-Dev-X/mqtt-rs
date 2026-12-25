---
title: "快速开始"
lang: zh-CN
description: "用几分钟快速上手 mqtt-rs：构建 CLI、启动 broker、发布与订阅、保留消息、共享订阅与 Python 绑定。"
tags:
  - docs
status: new
---

## 快速开始

本教程逐步带你用 `mqtt` 跑通第一条消息——从构建、起 broker，到 CLI 发布／订阅、
保留消息、共享订阅，再到 Python 绑定。命令来自仓库示例，输出为保留的历史样例，
不表示重新运行了协议测试。

!!! tip "跑通本教程之后"
    可继续查阅[认证与 TLS](guides/auth-tls.md)、[CLI 指南](guides/cli.md)
    或[协议合规](explanation/conformance.md)。

### 0. 前置条件与构建 :lucide-hammer:

需要 Rust 工具链（`rust-toolchain.toml` 锁定版本）。构建 CLI：

```bash title="构建 CLI：cargo build -p rs-mqtt-cli"
cargo build -p rs-mqtt-cli          # debug
cargo build --release -p rs-mqtt-cli   # 发布（lto + strip）
```

产物：`target/debug/mqtt`（或 `target/release/mqtt`，Windows 为 `.exe`）。下文以 debug 为例。
可用 `mqtt --lang en ...` 选择英文诊断，`mqtt --lang zh-CN ...` 选择简体中文。

### 1. 启动 broker :lucide-play-circle:

```bash title="运行：启动 broker"
./target/debug/mqtt broker --listen mqtt://127.0.0.1:1883
```

- 此回环明文监听仅供本机开发；重复使用 `--listen` 时，应为每个地址选择适合部署环境的配置。
- 认证用于验证凭据，不会授予主题访问权限。对外监听必须配置认证、ACL、TLS 并启用
  `--production`；参见[认证与 TLS 指南](guides/auth-tls.md)。

### 2. 发布与订阅（CLI） :lucide-send-horizontal:

**终端 A**——订阅（`--count 1` 收 1 条即退）：

```bash title="订阅：mqtt sub"
./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 'sensors/#' --qos 1
# 输出（实跑）：
# sensors/temp 22.5 [qos:1]
```

**终端 B**——发布（QoS1，至少一次）：

```bash title="发布：mqtt pub"
./target/debug/mqtt pub -u mqtt://127.0.0.1:1883 sensors/temp 22.5 --qos 1
```

- 主题过滤器支持通配：`+`（单层）、`#`（多层，含父层）；`$` 主题对首层通配免疫。
- 投递 QoS = min(发布 QoS, 订阅 QoS)：上例 `sub --qos 1` + `pub --qos 1` → `[qos:1]`；
  若 `sub` 未指定 `--qos`（缺省 0）则投递 `[qos:0]`。
- 载荷来源三选一：位置参数（`pub TOPIC PAYLOAD`）、`--stdin`、`--file`。
- 输出格式：`sub --format raw|json|hex|base64`；`pub --format` 控制输入解析。
- 退出码：`0` 成功 / `1` 一般错误 / `2` 参数错误 / `3` 连接失败 / `4` 协议错误。

### 3. 保留消息（Retained） :lucide-save:

保留消息使**新订阅**立即收到最近一次值（QoS0 也投递），空载荷 + `--retain` 清除：

```bash title="发布：mqtt pub --retain（保留值）"
# 发布保留值（终端 B）
./target/debug/mqtt pub -u mqtt://127.0.0.1:1883 sensors/temp 30.0 --retain --qos 1

# 新订阅立即收到（终端 A）
./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 'sensors/temp' --count 1
# 输出（实跑）： sensors/temp 30.0 [qos:0]
```

v5 下 `--retain` 与订阅选项 Retain Handling 交互（0 总是 / 1 仅新订阅 / 2 从不），
见 [协议合规](explanation/conformance.md)「保留与遗嘱」。

### 4. 共享订阅（Shared Subscriptions） :lucide-share-2:

`$share/{group}/{filter}` 组内**仅一个**成员收到每条消息（round-robin 默认），用于负载均衡的任务队列：

```bash title="共享订阅：mqtt sub --shared（2 worker）"
# 两个 worker 同组（各自终端）
./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 'jobs' --shared workers --count 1
./target/debug/mqtt sub -u mqtt://127.0.0.1:1883 'jobs' --shared workers --count 1

# 发布两条任务
./target/debug/mqtt pub -u mqtt://127.0.0.1:1883 jobs task-1 --qos 1
./target/debug/mqtt pub -u mqtt://127.0.0.1:1883 jobs task-2 --qos 1
# 实跑：worker1 收 task-1、worker2 收 task-2（组内择一，每条恰一个成员）
```

### 5. Python 绑定（`pyrs_mqtt`） :lucide-terminal:

先构建并安装 wheel：

```bash title="构建：maturin build（Python wheel）"
maturin build -m crates/mqtt-py/Cargo.toml -i .venv-uv/Scripts/python.exe --out target/wheels
uv pip install --python .venv-uv/Scripts/python.exe --reinstall target/wheels/pyrs_mqtt-*.whl
```

同步客户端（Paho 风格）：回调经 `set_on_message` 注册（**不是** `on_message = ...`，只读属性）；

```python title="Python 同步客户端"
import pyrs_mqtt

got = []
c = pyrs_mqtt.Client("mqtt://127.0.0.1:1883", client_id="py-1", keep_alive=30)
c.set_on_message(lambda m: got.append((m.topic, m.payload, m.qos)))
c.connect()
c.subscribe("sensors/+", {"qos": 1})   # options 是 dict，非关键字 qos=
c.loop_start()                          # 背景线程（Paho 对齐，no-op）
c.publish("sensors/1", b"22.5", qos=1)

# 等订阅回显（实跑）：[('sensors/1', b'22.5', 1)]
```

异步客户端（asyncio）：`AsyncClient` 的连接与 I/O 方法为原生 asyncio 协程，`Events` 支持
`await next()` 或 `async for`（无需初始化 `pyo3_async_runtimes`）：

```python title="Python 异步客户端"
import asyncio, pyrs_mqtt

async def main():
    c = pyrs_mqtt.AsyncClient()
    await c.connect("mqtt://127.0.0.1:1883", "py-async")   # 初始化后台引擎
    await c.subscribe("sensors/+", {"qos": 1})
    await c.publish("sensors/2", b"23.1", qos=1)
    events = c.events()
    msg = await asyncio.wait_for(events.next(), timeout=5.0)
    print(msg.topic, msg.payload)
    await c.disconnect()

asyncio.run(main())
```

更多 Python 示例（一次性 helper `publish.single/multiple`、遗嘱、TLS、v5、3.1）见
`examples/python/` 与 [API 参考](api/rust.md)。

Python 默认英文；仅关键字参数 `language="zh-CN"` 选择中文诊断，`language="auto"` 显式采用区域发现。
只读 `client.language` 返回不可变的已解析语言。

### 6. 下一步 :lucide-arrow-right-circle:

- [操作指南](guides/auth-tls.md)：认证档案与 TLS／mTLS、共享订阅、redb 持久化、`$SYS` 指标、压测。
- [CLI 指南](guides/cli.md)：`broker/pub/sub/bench/config/auth-hash/completions` 全部选项。
- [架构](explanation/architecture.md)：纯度边界、Actor 模型与背压。
- [协议合规](explanation/conformance.md)：MQTT 3.1／3.1.1／5.0 特性与测试映射。
- [安全态势](explanation/security-posture.md)：同类产品的已知 issue 与生产收紧清单。

[阅读认证与 TLS](guides/auth-tls.md){ .md-button .md-button--primary }
[查看 API 参考](api/rust.md){ .md-button }
[学习架构设计](explanation/architecture.md){ .md-button }
