---
title: "安装"
lang: zh-CN
description: "安装或构建 mqtt-rs：Rust 工具链、CLI 二进制、Python wheel、前置条件与验证命令。"
tags:
  - docs
status: new
---

## 安装

`mqtt-rs` 从源码构建。`0.1.0` 为首次发布候选，尚未发布公开安装包。

### 环境要求

| :material-language-rust: 要求 | 说明 |
| --- | --- |
| **Rust** | `1.100.0`，由 `rust-toolchain.toml` 固定；`Cargo.toml` 声明 MSRV 1.100 |
| :material-language-python: **Python** | 可选；普通稳定 ABI wheel 使用 CPython 3.9+，自由线程稳定 ABI 使用 3.15t |
| :material-monitor: **平台** | Linux、macOS 与 Windows |
| :material-hammer-wrench: **构建** | Rust 构建需要平台 C／C++ 链接器；Python wheel 需要 `maturin>=1.9.3,<2.0` |

### 构建 CLI

在 workspace 根目录运行：

```bash title="构建 CLI"
cargo build -p rs-mqtt-cli             # debug
cargo build --release -p rs-mqtt-cli   # 发布（LTO + strip）
```

产物为 `target/debug/mqtt` 或 `target/release/mqtt`（Windows 为 `.exe`）。运行 broker 并交换消息请参见[快速开始](quick-start.md)。

### 构建 Python 绑定

发行包名为 `pyrs-mqtt`，导入名为 `pyrs_mqtt`。使用目标解释器构建并安装 wheel：

```bash title="构建并安装 pyrs-mqtt"
python -m pip install "maturin>=1.9.3,<2.0"
python -m maturin build --release --locked -m crates/mqtt-py/Cargo.toml
python -m pip install --no-index --find-links target/wheels pyrs-mqtt==0.1.0
```

!!! note "每个解释器对应一种 ABI"
    普通 CPython 自 Python 3.9 起使用稳定 ABI（`cp39-abi3`）。自由线程 wheel 为 Python 3.15
    及以后版本单独构建（`abi3.abi3t`）。仅安装与当前解释器及平台兼容的 wheel。

### 验证安装

=== "CLI"

    ```bash title="验证 CLI"
    ./target/debug/mqtt --version
    ./target/debug/mqtt --help
    ```

=== "Python"

    ```python title="验证 Python 模块"
    import pyrs_mqtt

    print(pyrs_mqtt.Client, pyrs_mqtt.AsyncClient)
    ```

### 运行测试

=== "Rust"

    ```bash title="Rust workspace 测试"
    cargo test --workspace --all-features --locked
    ```

=== "Python"

    ```bash title="Python 测试"
    uv pip install --python .venv-uv -r crates/mqtt-py/pyproject.toml --extra test
    uv run --no-project --python .venv-uv python -m pytest crates/mqtt-py/tests/
    ```

### 下一步

- [快速开始](quick-start.md)：构建、启动 broker 并发布第一条消息。
- [功能特性](features.md)：协议覆盖、组件、传输与安全。
- [CLI](guides/cli.md)与[配置文件](guides/configuration.md)：命令、档案与 broker TOML 字段。
- [Python API](api/python.md)：完整的 `pyrs_mqtt` 接口。
