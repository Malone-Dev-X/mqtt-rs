# pyrs-mqtt

[English](README.md) | [简体中文](README.zh-CN.md)

Rust 驱动的 MQTT 3.1、3.1.1、5.0 客户端，适用于 CPython 3.9 及以后版本。
发行包名为 `pyrs-mqtt`，导入名为 `pyrs_mqtt`。0.1.0 为首次发布候选。

## 构建与安装

在 mqtt-rs workspace 根目录使用目标 Python 解释器：

```bash
python -m pip install "maturin>=1.9.3,<2.0"
python -m maturin build --release --locked -m crates/mqtt-py/Cargo.toml
python -m pip install --no-index --find-links target/wheels pyrs-mqtt==0.1.0
```

源码构建需要 Rust 与平台 C／C++ 链接器。普通 CPython 使用以 Python 3.9 为地板的稳定 ABI；
自由线程稳定 ABI wheel 为 Python 3.15 及以后版本单独构建。仅安装与解释器及平台兼容的 wheel。

## 同步客户端

先在 `127.0.0.1:1883` 启动 MQTT broker：

```python
import threading

import pyrs_mqtt

received = threading.Event()
client = pyrs_mqtt.Client("mqtt://127.0.0.1:1883", client_id="python-example")
client.set_protocol_version("5.0")
client.set_connect_timeout(5)
client.set_on_message(lambda message: (print(message.topic, message.payload), received.set()))

try:
    client.connect()
    client.subscribe("example/python", {"qos": 1})
    client.publish("example/python", b"hello", qos=1)
    if not received.wait(5):
        raise TimeoutError("no MQTT message received")
finally:
    client.disconnect()
```

回调在后台工作线程上串行执行；由显式 `disconnect()` 触发的回调在调用者线程上运行。
共享状态须同步访问。回调异常通过 `sys.unraisablehook` 报告。`subscribe()` 等待匹配的成功
SUBACK 后返回；broker 拒绝、断连或未收到 SUBACK 均抛出异常，SUBACK 等待上限为 10 秒。
订阅回调仅在成功确认后触发。

## 协议选择

- `"3.1"`／`"3"`：MQTT 3.1（`MQIsdp`，协议级别 3）。
- `"3.1.1"`／`"4"`：MQTT 3.1.1（`MQTT`，级别 4），默认值。
- `"5.0"`／`"5"`：MQTT 5.0（`MQTT`，级别 5）。

连接前设置协议；非法版本字符串抛出 `ValueError`。

## asyncio 集成

`AsyncClient` 提供后台驱动、原生 asyncio 协程方法（`connect`、`publish`、`publish_properties`、
`subscribe`、`subscribe_many`、`unsubscribe` 与 `disconnect`）以及异步 `Events` 消息流。
配置与回调访问器保持同步。`Events.next()` 可 await，也可使用 `async for` 迭代；
`await events.next()` 在消息流关闭后返回 `None`，后台断连返回空 `Message`。
取消等待中的 `next()` 不会丢弃已入队事件。

## 诊断语言

`Client`、`AsyncClient` 及 `publish.single/multiple` 接受仅关键字参数 `language="en"`。
`language="zh-CN"` 选择简体中文；`language="auto"` 显式采用标准区域环境／平台语言发现，
不读取 CLI 专用 `MQTT_LANG`。只读 `client.language` 返回已解析的语言快照，
后台命令和回调日志使用该快照。异常类型、`__cause__`、回调签名及 MQTT 数据保持不变。
Python／PyO3 转换错误、用户异常与系统／依赖详情不翻译。

完整中文 API 说明位于仓库 `docs/zh-CN/api/python.md`，签名构建时读取唯一 `.pyi` 来源。

## 验证与发布范围

通过 `test` extra 安装测试依赖，使用验证 wheel 的同一解释器：

```bash
uv pip install --python .venv-uv -r crates/mqtt-py/pyproject.toml --extra test
uv run --no-project --python .venv-uv python -m pytest crates/mqtt-py/tests/
```

测试覆盖回调、并发、MQTT 3.1／3.1.1／5.0、订阅确认、TLS、mTLS。
公网测试通过 `MQTT_PUBLIC_TESTS=1` 显式启用，`MQTT_PUBLIC_BROKERS` 覆盖逗号分隔的 URI 列表。
公网测试针对 Mosquitto／HiveMQ 的 TCP 客户端互操作，不验证公网 TLS／WebSocket。

预构建 wheel 是否可用取决于发布平台矩阵。WebSocket 握手与长时间生产 SLO 仍为发布限制，
候选的确切检查项目及平台见 workspace 发布指南。

## 许可证

MIT，源码和 wheel 分发均包含许可证文本。
