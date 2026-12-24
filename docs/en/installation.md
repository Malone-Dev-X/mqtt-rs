---
title: "Installation"
description: "Install or build mqtt-rs, including the Rust toolchain, CLI binary, Python wheels, prerequisites, and verification commands."
tags:
  - docs
status: new
---

## Installation

`mqtt-rs` builds from source. Version `0.1.0` is the first release candidate; no
public package has been published yet.

### Requirements

| :material-language-rust: Requirement | Details |
| --- | --- |
| **Rust** | `1.100.0`, pinned by `rust-toolchain.toml`; `Cargo.toml` declares MSRV 1.100 |
| :material-language-python: **Python** | Optional; CPython 3.9+ for ordinary stable-ABI wheels, 3.15t for the free-threaded stable ABI |
| :material-monitor: **Platform** | Linux, macOS, and Windows |
| :material-hammer-wrench: **Build** | A platform C/C++ linker for Rust builds; `maturin>=1.9.3,<2.0` for Python wheels |

### Build the CLI

From the workspace root:

```bash title="Build the CLI"
cargo build -p rs-mqtt-cli             # Debug build
cargo build --release -p rs-mqtt-cli   # Release build (LTO and stripping)
```

The executable is `target/debug/mqtt` or `target/release/mqtt` (`.exe` on Windows).
See the [Quick Start](quick-start.md) to run a broker and exchange messages.

### Build the Python Bindings

The distribution name is `pyrs-mqtt`; import it as `pyrs_mqtt`. Build and install
the wheel with the intended interpreter:

```bash title="Build and install pyrs-mqtt"
python -m pip install "maturin>=1.9.3,<2.0"
python -m maturin build --release --locked -m crates/mqtt-py/Cargo.toml
python -m pip install --no-index --find-links target/wheels pyrs-mqtt==0.1.0
```

!!! note "One ABI per interpreter"
    Ordinary CPython builds use the stable ABI starting at Python 3.9
    (`cp39-abi3`). Free-threaded wheels are built separately for Python 3.15 and
    later (`abi3.abi3t`). Install only a wheel compatible with the interpreter
    and platform in use.

### Verify the Installation

=== "CLI"

    ```bash title="Verify the CLI"
    ./target/debug/mqtt --version
    ./target/debug/mqtt --help
    ```

=== "Python"

    ```python title="Verify the Python module"
    import pyrs_mqtt

    print(pyrs_mqtt.Client, pyrs_mqtt.AsyncClient)
    ```

### Run the Tests

=== "Rust"

    ```bash title="Rust workspace tests"
    cargo test --workspace --all-features --locked
    ```

=== "Python"

    ```bash title="Python tests"
    uv pip install --python .venv-uv -r crates/mqtt-py/pyproject.toml --extra test
    uv run --no-project --python .venv-uv python -m pytest crates/mqtt-py/tests/
    ```

### Next Steps

- [Quick Start](quick-start.md): build, start a broker, and publish your first message.
- [Features](features.md): protocol coverage, components, transports, and security.
- [CLI](guides/cli.md) and [Configuration](guides/configuration.md): commands, profiles, and broker TOML fields.
- [Python API](api/python.md): the complete `pyrs_mqtt` interface.
