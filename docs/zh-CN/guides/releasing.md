---
title: "发布准备"
lang: zh-CN
description: "准备 mqtt-rs 发布的版本、打包、隔离安装、校验和、签名与上传前检查。"
tags:
  - docs
status: new
---

## 发布准备

`0.1.0` 是本地首个发布候选。本指南覆盖 Python wheel、sdist 和 CLI 产物的构建与验证；
Rust crates 暂不发布。创建公开 tag 或向 PyPI、crates.io 上传前，须确认远程仓库与账号权限。

验证范围与结果见 [0.1.0 本地验证记录](../history/releases.md)。

Rust 库 crate 通过 workspace 路径依赖或 Git 依赖
（`git = "https://github.com/Malone-Dev-X/mqtt-rs"`）使用，不从 crates.io 获取。本流程不发布
crate、不提升 Rust 版本，也不创建 tag 或 Release。受支持的 crate-root facade、保留的高级模块、
`#[non_exhaustive]` 枚举策略与 1.0 前迁移规则见
[Rust API 的库级 facade 与兼容性](../api/rust.md#library-facades)。

### 版本与许可证

- Rust 版本单一来源为根 `Cargo.toml` 的 `workspace.package.version`。
- Python `project.dynamic = ["version"]` 从 Cargo 派生版本，不单独填写版本号。
- 内部 workspace 依赖同时写明 `version` 和 `path`。更改版本时同步更新这些版本要求。
- `LICENSE` 为 MIT；每个 crate 的 `LICENSE` 是根许可证的分发副本，内容须保持一致。
- 更新根 `CHANGELOG.md`，明确行为变化、兼容性和未验证项。

公开仓库为 [Malone-Dev-X/mqtt-rs](https://github.com/Malone-Dev-X/mqtt-rs)；
Rust crates 与 Python 包元数据使用该仓库地址以及文档站点
[malone-dev-x.github.io/mqtt-rs](https://malone-dev-x.github.io/mqtt-rs/)。

### 可重复的本地打包

打包器只在本地构建与验证，不上传 PyPI / crates.io、不创建 tag 或 GitHub Release。
目标目录须不存在或为空；最终交付前会验证清单、SHA-256、crate / sdist / wheel 元数据，
以及 CLI 归档内容。CLI 产物为当前主机的 ZIP/TAR 归档，不包含系统安装包。

在 Windows PowerShell 中构建 Rust crates、Python sdist、当前平台 CLI 归档，以及普通和自由线程 ABI wheel：

```powershell
uv python install 3.9 3.15t
python scripts/package_release.py build `
    --output target/release-dist `
    --python (uv python find 3.9) `
    --python (uv python find 3.15t)
python scripts/package_release.py verify --output target/release-dist
```

CI 将同一流程拆为共享产物、平台产物和最终汇总验证三个阶段；最终目录含 `release-manifest.json`
与 `SHA256SUMS`。构建失败时不会交付半成品，非空输出目录也不会被覆盖。

这里的“可重复”指入口、产物契约和校验流程可重复执行；不同时间、构建工具、解释器或
runner 的产物不保证逐字节相同。Rust 工具链由 `rust-toolchain.toml` 固定，其他工具
与解释器仍按声明的版本范围选择。

每个 CLI target 都须有普通和自由线程两种 ABI wheel，wheel 平台标签须匹配该 target。
CI 汇总当前显式要求 Linux x86_64 与 Windows x86_64；因 GitHub 托管 macOS runner
暂不可用，macOS arm64 暂时排除。
手动汇总或复核完整发布矩阵时，对 `assemble` 和 `verify` 重复传入 `--expected-target`；
省略该参数时，只验证目录中已声明的 CLI target，不推断缺少的平台。例如复核 Windows 单平台：

```powershell
python scripts/package_release.py verify --output target/release-dist `
    --expected-target x86_64-pc-windows-msvc
```

### Rust 与 CLI

在 workspace 根目录运行：

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
cargo +1.100.0 check --workspace --all-features --locked
cargo +1.100.0 check -p rs-mqtt-proto -p rs-mqtt-session --no-default-features --locked
cargo build --release --locked -p rs-mqtt-cli
cargo package --workspace --locked
```

`cargo package` 会逐个解包并编译 `.crate`，检查发布包能否独立构建；
产物位于 `target/package/`。仅在本地准备未提交候选时添加 `--allow-dirty`，
正式上传前应提交发布文件并重新构建，避免把带 dirty 标记的候选当作最终产物。
打包成功不代表已确认 crates.io 名称可用或具有发布权限。

Windows 的 mqtt-py Rust 测试需要显式选择 Python 并让测试进程找到对应 DLL：

```powershell
$env:PYO3_PYTHON = (Resolve-Path '.venv-uv/Scripts/python.exe').Path
$basePythonDir = ((Get-Content '.venv-uv/pyvenv.cfg' |
    Select-String '^home\s*=').Line -replace '^home\s*=\s*', '')
$env:PATH = $basePythonDir + ';' + $env:PATH
cargo test --workspace --all-features --locked
```

CLI 二进制为 `target/release/mqtt.exe`（Windows）或 `target/release/mqtt`（Unix）。
可重复打包命令会先检查 `--version`、`--help`，再将二进制、`README.md`、`LICENSE`
和 `CHANGELOG.md` 打入带版本号与 Rust target 的平台归档。
Unix 归档中的 `mqtt` 权限为 `0755`，文档为 `0644`；校验器拒绝不可执行的 Unix 二进制
和 CLI 归档中的链接、目录或其他非普通文件。

### Python wheel 与 sdist

普通 CPython wheel 的稳定 ABI 地板为 Python 3.9；自由线程稳定 ABI wheel 单独使用
Python 3.15t 构建。不要把两种 ABI 的单个平台构建结果称作完整跨平台发布矩阵。

上方的 `build` 命令使用 `uv python find` 传入的两个解释器分别构建 ABI wheel，并由 Cargo 派生版本生成 sdist。
构建 wheel 前，先在 sdist 的临时副本中离线移除 workspace 专用的锁文件条目，再以
`maturin build --locked` 构建；不会改写原始 sdist 或仓库锁文件。
sdist 校验与解包共享路径检查，拒绝绝对路径、Windows 驱动器路径、链接和重复成员。

两种 Windows wheel 的文件名应分别包含 `cp39-abi3-win_amd64` 和
`cp315-abi3.abi3t-win_amd64`，源码包为 `pyrs_mqtt-0.1.0.tar.gz`。

检查包内元数据与文件：

- `Name: pyrs-mqtt`、`Version: 0.1.0`、`Requires-Python: >=3.9`。
- `License-Expression: MIT`，许可证文件、Markdown 长描述、`test` extra。
- wheel 带有 `__init__.pyi` 和 `py.typed`；sdist 带有本地路径依赖源码与 `Cargo.lock`。
- sdist / wheel 不含本机虚拟环境、构建产物或未提交的 `scripts/`。
- 使用 `uvx twine check --strict` 检查 wheel 和 sdist。

将 wheel 安装到对应的全新环境，再从 `pyproject.toml` 安装测试依赖：

```powershell
uv pip install --python .venv-release39 `
    target/release-dist/pyrs_mqtt-0.1.0-cp39-abi3-win_amd64.whl
uv pip install --python .venv-release39 `
    -r crates/mqtt-py/pyproject.toml --extra test
uv run --no-project --python .venv-release39 python -m pytest crates/mqtt-py/tests/
```

对 `.venv-release315t` 和对应 wheel 重复上述步骤。两次完整本地测试依次执行，
避免争用测试 broker 的 `127.0.0.1:18830`。自由线程环境须确认导入扩展后
`sys._is_gil_enabled()` 仍为 `False`。

另建隔离环境，仅安装 sdist，验证其构建不依赖 workspace 外的源码。
测试默认不访问公网；需要公网互操作验证时，显式设置 `MQTT_PUBLIC_TESTS=1`，
并用 `MQTT_PUBLIC_BROKERS` 选择测试 URI。公网 TCP 结果不能替代 TLS / WebSocket 验证。

### 产物校验与上传前检查

发布准备目录默认为 `target/release-dist/`，不会自动提交构建产物。`verify` 会重新检查
产物清单与校验和；`SHA256SUMS` 覆盖所有发布产物及 `release-manifest.json`，但不包含自身。

#### 发布签名（ed25519）

`package_release.py sign` 用 ed25519 密钥对 `SHA256SUMS` 与 `release-manifest.json` 签名，
并在每个文件旁写出自描述 `<file>.sig`（JSON 内嵌签名公钥）。被签的校验和文件间接覆盖其余
全部产物。签名文件放在被签文件旁、不进入严格的 manifest 文件集。

- **信任集**（`scripts/release-trust-set.json`）：受信任公钥（base64）列表，每项带标签。
  验签接受**任一**受信任公钥签出的签名，因此可支持多维护者与密钥轮换——新旧钥并存，先加新钥
  再撤旧钥。切勿提交私钥（`release-signing*.key` 已在 `.gitignore` 中）。
- **私钥**（带外交付）：base64 ed25519 私钥，由维护者本地持有并作为 CI 的 `RELEASE_SIGNING_KEY`
  GitHub Actions secret 传入。可通过 `release_sign.keygen()` 本地生成密钥对，私钥不入仓库。
- **验签**（`package_release.py verify`）为 fail-secure：配置了信任集时（仓库已提交）强制校验
  两个签名，缺失或无效即失败；本地无信任集时打印告警并跳过验签，以便无密钥的本地构建仍可运行。

```bash
uv run --no-project --with cryptography python scripts/package_release.py sign \
  --output target/release-dist --private-key /path/to/release-signing.key
uv run --no-project --with cryptography python scripts/package_release.py verify \
  --output target/release-dist
```

实际上传前仍需确认：

1. PyPI / crates.io 包名与账号权限、远程仓库地址和最终 tag。
2. 发布文件已提交，最终产物重新构建并核对校验和。
3. CI 在真实远程 runner 上通过；覆盖率、fuzz 与 Linux/macOS wheel 不冒称本机已验证。
4. 在声明的最低 Rust 1.100 上重跑 workspace / `no_std` 检查，并保留 CI 的 MSRV 回归门禁。
5. 已知的 WebSocket 握手、长时间浸泡及参考硬件 SLO 限制在发布说明中保留。
6. 运行 `uv run scripts/docs/build.py --strict`，以当前 API 指纹构建中英双语文档。
