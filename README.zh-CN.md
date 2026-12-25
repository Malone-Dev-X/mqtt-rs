# mqtt-rs

[English](README.md) | [简体中文](README.zh-CN.md) | [GitHub](https://github.com/Malone-Dev-X/mqtt-rs) | [中文文档](https://malone-dev-x.github.io/mqtt-rs/zh-CN/)

单机 MQTT 引擎（Rust），包含 Broker、Client、CLI 与 Python 绑定。
支持 MQTT 3.1（legacy）、3.1.1 和 5.0，含 Properties、Reason Codes、流控、共享订阅、遗嘱与保留消息。

## 文档

完整文档见 [`docs/zh-CN/index.md`](docs/zh-CN/index.md)，按入门指南、用户指南、API 参考、
性能、设计说明、历史记录、更新日志与许可证组织。
运行 `uv run scripts/docs/build.py --strict` 构建**两种语言**，输出为 `site/en` 与 `site/zh-CN`，根目录默认英文：

- **入门指南**：[安装](docs/zh-CN/installation.md)、[快速开始](docs/zh-CN/quick-start.md)、
  [功能特性](docs/zh-CN/features.md)。
- **用户指南**：[认证与 TLS](docs/zh-CN/guides/auth-tls.md)、[共享订阅](docs/zh-CN/guides/shared-subs.md)、
  [持久化](docs/zh-CN/guides/persistence.md)、[`$SYS`](docs/zh-CN/guides/sys-topic.md)、
  [配置文件](docs/zh-CN/guides/configuration.md)、[命令行工具](docs/zh-CN/guides/cli.md)、
  [发布准备](docs/zh-CN/guides/releasing.md)。
- **API 参考**：[Rust API](docs/zh-CN/api/rust.md)、[Python API](docs/zh-CN/api/python.md)、
  [本地化](docs/zh-CN/api/localization.md)、[词汇表](docs/zh-CN/api/glossary.md)。
- **性能**：[基准测试](docs/zh-CN/performance/benchmarks.md)、[性能报告](docs/zh-CN/performance/report.md)。
- **设计说明与历史**：[架构](docs/zh-CN/explanation/architecture.md)、
  [协议合规](docs/zh-CN/explanation/conformance.md)、[ADR](docs/zh-CN/adr/index.md)、
  [发布证据](docs/zh-CN/history/releases.md)。
- [更新日志](docs/zh-CN/changelog.md)与[许可证](docs/zh-CN/license.md)。

## 快速开始

构建：

```bash
cargo build -p rs-mqtt-cli        # debug
cargo build --release -p rs-mqtt-cli
```

### 1. broker

```bash
# 仅供本机开发；其他主机无法访问此地址。
./target/debug/mqtt broker --listen mqtt://127.0.0.1:1883
```

认证用于验证凭据，**不等于**主题访问授权。对外监听时须同时配置认证、主题 ACL
和 TLS，并启用 `--production`；参见[认证与 TLS 指南](docs/zh-CN/guides/auth-tls.md)。

### 2. pub

```bash
# 内联载荷
./target/debug/mqtt pub "sensors/temp" "22.5" --qos 1 --retain -u mqtt://127.0.0.1:1883
# stdin / 文件 / 属性
echo hello | ./target/debug/mqtt pub "sensors/log" --stdin --qos 0 -u mqtt://127.0.0.1:1883
./target/debug/mqtt pub "sensors/temp" "22.5" --prop k=v --format json -u mqtt://127.0.0.1:1883
```

### 3. sub

```bash
# 通配符 + 计数
./target/debug/mqtt sub "sensors/+" --qos 1 --count 5 -u mqtt://127.0.0.1:1883
# 共享订阅
./target/debug/mqtt sub "jobs" --shared workers -u mqtt://127.0.0.1:1883
```

### 4. Python 绑定

```bash
maturin build --release --locked -m crates/mqtt-py/Cargo.toml
pip install target/wheels/pyrs_mqtt-*.whl
```

```python
import pyrs_mqtt

c = pyrs_mqtt.Client("mqtt://127.0.0.1:1883", client_id="py-1", keep_alive=30)
c.set_on_message(lambda m: print(m.topic, m.payload))
c.connect()
c.subscribe("sensors/+", {"qos": 1})
c.loop_start()
c.publish("sensors/1", b"22.5", qos=1)
```

异步（asyncio）：`AsyncClient` 的连接与 I/O 方法为原生 asyncio 协程，`Events` 支持 `await next()` 与 `async for`：

```python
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

### bench / config

```bash
./target/debug/mqtt bench -u mqtt://127.0.0.1:1883 --connections 100 \
  --rate 1000 --duration 10 --qos 1 --payload-size 1024 --fanout 1
# 随机流（每条消息随机 topic + 随机载荷，防确定性缓存）
./target/debug/mqtt bench -u mqtt://127.0.0.1:1883 --generate --rate 200 --duration 5
./target/debug/mqtt config add dev --uri mqtt://127.0.0.1:1883
./target/debug/mqtt sub "x/+" -p dev -u mqtt://127.0.0.1:1883
```

退出码：0 成功 / 1 一般错误 / 2 参数错误 / 3 连接失败 / 4 协议错误。

终端着色：`--color auto|always|never`，缺省按 TTY 检测，`NO_COLOR`／`TERM=dumb` 优先禁用；管道默认纯文本。

## 语言选择

CLI `--lang auto|en|zh-CN` 优先于 `MQTT_LANG`、标准区域环境、平台语言和英文回退。
`--lang auto` 采用自动发现。Python `Client`、`AsyncClient`、`publish.single/multiple`
接受仅关键字参数 `language="en"`；`"auto"` 显式启用标准发现，不读取 `MQTT_LANG`。
只读 `client.language` 返回不可变的解析结果。机器标签、命令／选项／配置键、MQTT 数据、
异常／原因链及退出码保持原有契约。详见[本地化](docs/zh-CN/api/localization.md)。

## 布局

见[架构](docs/zh-CN/explanation/architecture.md)（模块契约、纯度边界、Actor 模型、背压）。
[协议合规](docs/zh-CN/explanation/conformance.md)映射测试，[ADR](docs/zh-CN/adr/index.md)保留决策，
[性能报告](docs/zh-CN/performance/report.md)保留带日期的证据。

## 未验证项

参考硬件（8C/16G）SLO 与 24h 浸泡在交付环境标注「未验证」；TLS 单向握手与 mTLS（客户端证书）
曾实测（`crates/mqtt-py/tests/test_tls.py`，4 用例），本地 WS/WSS 与 2026-12-14 公网
TCP／TLS／WS／WSS 矩阵（72/72）记录见[互操作](docs/zh-CN/explanation/interop.md)。
详见性能报告与协议合规清单中的验证范围。

## 发布

当前 `0.1.0` 为首次发布候选。变更说明见 [CHANGELOG.md](CHANGELOG.md)，
构建、隔离安装、校验和及上传前检查见[发布指南](docs/zh-CN/guides/releasing.md)。
Python 包版本由 workspace Cargo 版本派生；最低 Python 版本为 3.9。
项目采用 [MIT License](LICENSE)，每个可独立分发的 crate 均附带同一许可证。
