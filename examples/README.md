# examples/

各入口的可运行示例与门禁脚本。

| 文件 | 语言 | 用途 | 前置条件 |
|---|---|---|---|
| `cli/quickstart.sh` | bash | CLI 快速上手：起 broker → 订阅 → 发布（管道纪律：业务数据走 stdout） | `cargo build -p rs-mqtt-cli`；自包含（随机端口 + trap 清理，跨平台 bash） |
| `bench_mpub.sh` | bash | 多发布进程 QoS0 吞吐门禁（N 进程并发打 broker，汇总 msg/s + p99） | WSL/Linux；release 构建；可用 `MQTT_BIN` / `MQTT_BENCH_LOG_DIR` 覆盖默认路径 |
| `interop_paho.py` | Python | paho-mqtt ↔ 本仓 broker 互操作（明文 18883 + TLS 18884 双通道） | WSL/Linux；`pip install paho-mqtt`；双端口 broker；CA 默认用仓库测试证书，可用 `MQTT_CA_CERT` 覆盖 |
| `python/sync_example.py` | Python | 同步 `Client`（Paho 风格：`on_message` 回调 + 订阅/发布） | 安装 wheel（`maturin build` + `uv pip install`）+ 本地 1883 broker |
| `python/async_example.py` | Python | `AsyncClient` + `Events`（阻塞 `next()` 经 `asyncio.to_thread` 消费） | 同上 |
| `python/pub_sub_retain.py` | Python | 保留消息（paho `pub_sub_retain`：保留值 → 新订阅即得 → 空载荷清除） | 同上（1883） |
| `python/pub_sub_lwt.py` | Python | 遗嘱（paho `pub_sub_lwt`：子进程异常退出 → broker 代理发布 will） | 同上（1883） |
| `python/pub_sub_shared.py` | Python | 共享订阅（`$share/<group>/<topic>` 组内 round-robin 择一，任务队列范式） | 同上（1883） |
| `python/pub_sub_mqtt31.py` | Python | legacy MQTT 3.1 示例（A5：`set_protocol_version('3')` 连接往返，`'3.1'` 级别语义钉底） | 同上（1883） |
| `python/pub_sub_mqttv5.py` | Python | v5 特性（User Properties 往返 + 会话参数；`'3.1.1'`/`'5.0'` 协议版本语义注记） | 同上（1883） |
| `python/pub_sub_tls.py` | Python | TLS（`mqtts://` + `tls_set(ca_pem)` CA 校验真握手；mTLS 用 `tls_set(ca, client.crt, client.key)` + broker `--tls-client-ca`；证书夹具 `crates/mqtt-py/tests/certs/`） | 同上 + TLS broker：`mqtt broker --listen mqtts://127.0.0.1:18884 --tls-cert ... --tls-key ...`（mTLS 追加 `--tls-client-ca ca.crt`） |
| `../crates/mqtt-client/examples/mqtt31.rs` | Rust | legacy MQTT 3.1（A5）连接/订阅/发布/收（`ClientConfig::protocol_version(V31)`） |  |
| `../crates/mqtt-client/examples/basic_pubsub.rs` | Rust | 最小连接/订阅/发布/收消息（`ClientEvent` 通道消费） | `cargo run -p rs-mqtt-client --example basic_pubsub` + 本地 1883 broker |
| `../crates/mqtt-client/examples/event_pump.rs` | Rust | 事件泵惯用法（`timeout_at` + 逐事件处理——「回调风格」的替代模式） | 同上 |
| `../crates/mqtt-broker/examples/soak.rs` | Rust | 无泄漏门禁：M 条消息灌入后路由状态不变、会话队列有界（纯引擎，无 TCP） | `cargo run -p rs-mqtt-broker --example soak --release` |
| `../crates/mqtt-broker/examples/enhanced_auth.rs` | Rust | MQTT 5 首次增强认证：两轮挑战、最终服务端数据校验及 QoS 1 消息投递；固定字节仅演示 API | `cargo run -p rs-mqtt-broker --example enhanced_auth --locked`；自包含回环 broker/client |

CodSpeed 微基准位于各 crate 的 `benches/`（Divan + `codspeed-divan-compat`）；
`crates/mqtt-py/benchmarks/` 承载 `pytest-codspeed`。手工负载、浸泡和磁盘诊断继续使用现有 Rust 工具
（见 `docs/en/performance/benchmarks.md` / `docs/zh-CN/performance/benchmarks.md`）。

## 约定（crate 目录结构对齐）

- 示例放所属 crate 的 `crates/<crate>/examples/`；跨语言/跨 CLI 的脚本与 Python 示例放根 `examples/`。
- 依赖运行 broker 的示例须在文件头注明前置条件（Rust 示例用 `//!` doc、Python 用模块 docstring、shell 用注释头）。
- 示例须过 `cargo clippy --workspace --all-targets`（Rust）；Python 示例随 pytest 生态维护。

## 快速上手（本机）

```bash
# 1. 起 broker（仅本机开发）
cargo run -p rs-mqtt-cli -- broker --listen mqtt://127.0.0.1:1883
# 2. Rust 示例
cargo run -p rs-mqtt-client --example basic_pubsub
cargo run -p rs-mqtt-client --example event_pump
# 3. Python 示例（先构建安装 wheel）
maturin build -m crates/mqtt-py/Cargo.toml -i .venv-uv/Scripts/python.exe --out target/wheels
uv pip install --python .venv-uv/Scripts/python.exe --reinstall target/wheels/pyrs_mqtt_py-0.1.0-cp315-cp315-win_amd64.whl
.venv-uv/Scripts/python.exe examples/python/sync_example.py
.venv-uv/Scripts/python.exe examples/python/async_example.py
```
