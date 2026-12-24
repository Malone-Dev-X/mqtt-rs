## 项目特定规则

### 文档与注释的内容边界
- 直接说明 mqtt-rs 的接口、行为、约束和验证结果，不夹杂无关项目类比、工具宣传、模板残留或对话过程。
- 外部项目仅在解释实际依赖、兼容性、互操作或 MQTT 实现比较时引用；历史验收记录保留原始事实与数字。
- 注释只保留项目内自包含信息，不引用仓库外的内部规格章节号（如 `§6`、`§5.1`）；用具体行为或约束描述替代。

### 注释与文档字符串规范
- 注释解释“为什么”（设计原因、约束、不变量），不复述代码已清晰表达的“做什么”；仅复述显式操作的注释应删除或改写。
- 公共 Rust 项（类型、trait、type alias、字段、枚举变体、函数、方法、关联函数）必须有 rustdoc；10 个库 crate 根启用 `#![warn(missing_docs)]`。
- Python 公共 API 以 `crates/mqtt-py/pyrs_mqtt.pyi` 清单为准：每个公共类、属性、方法、特殊方法（含 `_OptionAttributes`）都有非空 docstring；运行时 `#[pyclass]` / `#[pymethods]` / `#[pyfunction]` 文档与 stub 口径保持一致。
- 文档字符串使用简洁英文：首句为功能/契约摘要，标识符用反引号，复杂条件用列表，关键公共入口用带语言标签的代码块；Rust 示例须能通过 `cargo test --doc`。
- 文档/注释检查命令：
  ```bash
  RUSTFLAGS="-D missing_docs" cargo check --workspace --all-features --locked
  cargo doc --workspace --no-deps --document-private-items
  cargo test --doc --workspace --all-features --locked
  uv run --no-project python scripts/docs/api_check.py
  uv run --no-project python -m unittest discover -s scripts/docs/tests
  ```

### pyo3 0.30 编程约束
- `#[pyo3(get, set)]` 不能用于方法，须拆分为独立的 getter/setter pymethod
- `async fn pymethod` 不能跨 await 持有 `Python` GIL token（`!Send`），须移除 `py` 参数或确保 future 是 `Send`
- `Py<T>` 是 `Send+Sync`，真正 `!Send` 的是 `Python` GIL token
- `PyErr` 是 `Send+Sync`，可在 async 块内直接创建

### SSOT（单一事实源）
- 相同结构体仅定义一次（如 `SubscribeOptions` 在 `mqtt-proto`），其他 crate 复用
- 避免在多处重复定义相同字段/结构
- `.pyi` TypedDict 与 Rust 结构体需手动保持同步

### clippy 零容忍原则
- 不要轻易用 `#[allow(clippy::*)]` 压制警告
- 应通过重构代码消除警告（如 `too_many_arguments` 用结构体封装参数）
- 移除不必要的 `#[allow]`，而非保留
- **cargo 走 WSL、提交 hook 走 Windows 工具链**：WSL 里 clippy 可能命中缓存而不复跑 lint；`git commit` 的 prek hook 在 Windows 上全新编译并跑 clippy，会暴露 WSL 已放行/新增的 lint（v012 命中 `map_or`、v015 命中 `field_reassign_with_default`）。提交前先在 WSL `cargo clean -p <crate>` 再跑 `clippy --all-targets --all-features` 复验。

### 模块化与单一职责
- 避免"上帝文件"，按职责拆分模块（命令、状态、属性、回调、消息、事件、命令处理器、同步/异步客户端）
- 每个模块文件控制在合理行数内（< 200 行）

### crate 目录结构（统一组织规范）
- 所有 `crates/*` crate 统一标准布局：`src/`（库/二进制源码；**单元测试是兄弟模块，置于 `src/tests.rs`（程序根）或 `src/<dir>/tests.rs`（子模块）——测试文件即 module，logic 文件保持纯（仅 `#[cfg(test)] mod tests;` 声明，无测试的无需声明）**）、`tests/`（集成测试，顶层 `.rs`；`mqtt-py` 用 `crates/mqtt-py/tests/` 承载 pytest）、`examples/`（示例/手工性能诊断）、`benches/`（CodSpeed/Divan 基准；`crates/mqtt-py/benchmarks/` 承载 pytest-codspeed）。
- 「可选」：仅当某目录确有对应文件时才声明；不得创建空的 `tests/`/`examples/`/`benches/`。例：只有单元测试、无集成测试的 crate 不设 `tests/`（`mqtt-codec`、`mqtt-proto`、`mqtt-router` 等用兄弟 `src/tests.rs`）；`mqtt-broker`/`mqtt-py` 的 `tests/` 承载集成/pytest。
- 私有访问：需访问 crate 私有字段的测试放在 `src/` 的兄弟 test module 内（保留父子模块嵌套以复用私有访问，如 `mqtt-session` 的 `Session` 字段）；不得迁移到顶层 `tests/` 集成 crate（私有访问失效）。
- 新增或重构 crate / 调整目录时遵循本规范，保持布局一致、便于跨 crate 协作。

### Python 测试生态
- Python 功能测试应使用 pytest，放在 `crates/mqtt-py/tests/` 下
- 不应将测试脚本放在 `/tmp` 临时文件中
- 与 Rust `cargo test` 并行运行；Windows 须遵守下文的 broker 二进制占用约束。

### mqtt-py 测试（Windows；pyo3 混合模式 extension-module + auto-initialize）
- pytest 默认启动 `target/debug/mqtt.exe`；进程运行期间 Windows 不允许 Cargo 替换该文件（`os error 5`）。需要重新链接 broker 时先完成 Rust 构建，再运行 pytest；需要并行重建时，先复制已构建的 broker，并通过 `MQTT_TEST_BROKER` 指定独立副本。
- pyo3 以「混合模式」构建（workspace 级 feature `extension-module + auto-initialize`）：wheel 不链接 libpython（宿主解释器提供），同时 `cargo test --lib` 生成的测试二进制可进程内初始化解释器（导入 `python3xx.dll`）。
- 跑 lib 测试需让测试二进制找到解释器目录（pyo3 构建期用 `PYO3_PYTHON` 选定解释器，测试运行期 `python3xx.dll` 必须在 PATH）：
  ```powershell
  $h = (Get-Content .venv-uv/pyvenv.cfg | Select-String '^home' -Context 0,0).Line -replace '^home = '
  $env:PYO3_PYTHON = (Resolve-Path .venv-uv\Scripts\python.exe).Path  # 须绝对路径（build 脚本 cwd 是包根）
  $env:PATH += ";" + $h
  cargo test -p rs-mqtt-py --lib
  ```
  （`home` 行指向 uv 管理的基础解释器目录，如 `C:\...\uv\python\cpython-3.15-...\`，内含 `python315.dll`。）
- 换 Python 版本须先 `cargo clean -p rs-mqtt-py`（pyo3 build-config 缓存旧解释器，否则仍链接旧 `python3xx.dll`）。
- wheel 门禁不变：`maturin build -m crates/mqtt-py/Cargo.toml -i .venv-uv/Scripts/python.exe` → `uv pip install --reinstall` → 导入 + `pytest crates/mqtt-py/tests`（61 用例）。
- 两种 ABI 分别调用 `maturin build`，每次只指定一种解释器；同次混合传入 Python 3.9 与 3.15t 会使普通 wheel 退化为 `cp39-cp39`。分别构建并核对 `cp39-abi3` 与 `cp315-abi3.abi3t` 标签。

### 认证与 TLS（M9 / B3，已实测）
- `--auth-file <json>`：`{"users":[{"user","salt","iterations","hash"}]}` 加盐迭代 SHA-256（经 `mqtt auth-hash` 生成），旧明文 `password` 条目加载时拒绝；CLI 加载后置 `require_auth=true`（broker 内部 `BrokerShared.auth` = `UserListAuth`）。认证文件仍须 `chmod 600`、勿入仓库/日志；`auth-hash` 以命令行参数接收密码，避免把生产密钥留在 shell 历史中。
- v5 增强认证（AUTH `auth_challenge`）该认证器未实现 → 默认 `Reject`（fail-secure）。
- mTLS：`broker --tls-client-ca <ca.pem>` → transport `WebPkiClientVerifier`（默认 Deny 匿名客户端）；客户端 `tls_set(ca, client.crt, client.key)`。
- 证书夹具：`crates/mqtt-py/tests/certs/`（ca.crt/ca.key、server.crt/server.key、client.crt/client.key；CA 自签，10 年，仅测试）。重建时须保证 `ca.crt` 能验 `server.crt`/`client.crt`；本仓无 openssl，可用 `uv run --with cryptography` 生成。
- `bench --generate`：Xorshift 随机 topic（`bench/w{worker}/{seq}`）+ 随机载荷；报告 `payload:` 行标注 `(random)`。

### CLI 工程选型（mqtt-cli；规范见「CLI 工程规范」，依赖中立版约束职责/流/退出码）
- **交互**：`dialoguer`（TTY 门控；`-q`/非交互环境禁用，缺输入按用法错误退出码 2）
- **进度**：`indicatif`（仅 stderr TTY 且未禁用时显示；否则 `ProgressDrawTarget::hidden()`；非 TTY 不得输出动画/控制序列）
- **终端能力/颜色**：`console`（Style/Term；`NO_COLOR` 存在即生效、`TERM=dumb` 禁用，优先于 `--color always`；stdout/stderr 分 TTY 检测）
- **错误**：应用层（mqtt-cli）`miette`（图形化诊断写 stderr；顶层 `std::process::ExitCode` 显式映射 0/1/2/3/4）；**库层**保持 `thiserror`（mqtt-proto/codec/session/router/broker/client 不变）
- **补全**：`clap_complete`（`mqtt completions <shell>`，脚本写 stdout、零日志）
- 输出流纪律：stdout 仅业务数据（经 `output::emit_line`，BrokenPipe 不 panic）；日志/进度/错误/提示一律 stderr
