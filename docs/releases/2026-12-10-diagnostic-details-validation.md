# Diagnostic detail validation / 诊断详情验证

Date / 日期：2026-12-10. Platform / 平台：Windows x86-64, CPython 3.15.2.

## Scope / 范围

Typed client/broker/transport causes, bilingual CLI/Python messages, presentation
redaction, and CLI diagnostic/logging boundaries were verified locally. Rust
library errors retain their original sources; diagnostic rendering uses sanitized
text. Authentication/ACL and enhanced-authentication callback failures remain
generic. MQTT wire values, persistence behavior, CLI exit codes, Python exception
classes, and application data were not redesigned.

本次在本地验证客户端／broker／传输的类型化原因、CLI／Python 双语消息、展示脱敏及
CLI 诊断／日志边界。Rust 库错误保留原始来源，诊断展示使用脱敏文本；认证／ACL 和
增强认证回调失败仍为通用说明。未重新设计 MQTT 线协议值、持久化行为、CLI 退出码、
Python 异常类或应用数据。

## Results / 结果

| Gate / 门禁 | Result / 结果 |
| --- | --- |
| `cargo test --workspace --all-features --locked --quiet` | 648 passed in 19 nonempty suites / 19 个非空测试组共 648 项通过 |
| Workspace Clippy, all targets/features, `-D warnings` | Passed / 通过 |
| `cargo fmt --all --check` | Passed / 通过 |
| proto/session `--no-default-features` check | Passed / 通过 |
| Python Rust unit tests | 19 passed / 19 项通过 |
| Python 3.15 wheel build, reinstall, import | Passed; `cp315-abi3.abi3t-win_amd64` / 通过 |
| Installed-wheel pytest suite | 360 passed, 12 opt-in public-broker tests skipped / 360 项通过，12 项公共 broker 测试按默认设置跳过 |
| Documentation script tests | 23 passed / 23 项通过 |
| Catalogs, runtime inventory, API metadata, page fingerprints | Passed / 通过 |
| Strict English/Chinese documentation builds and internal links | Passed / 通过 |
| Changed Markdown lint | Passed / 通过 |

The Python Rust tests use the worktree interpreter via absolute `PYO3_PYTHON`
and its base interpreter directory on `PATH` for DLL discovery. Wheel installation
completed before pytest began. No artifact was uploaded or published.

Python Rust 测试通过绝对路径 `PYO3_PYTHON` 指定工作区解释器，并将其基础解释器目录加入
`PATH` 以发现 DLL；wheel 安装完成后才开始 pytest。未上传或发布产物。

## Diagnostic boundary regressions / 诊断边界回归

Independent review of the pre-public baseline range reproduced three credential leaks:
Debug-escaped quoted keys/values, comma/semicolon-separated Authorization
parameters, and punctuation inside URI query values. Regression tests failed
before the fixes in the pre-public baseline and passed afterward. Coverage includes shared
sanitizer idempotence, CLI diagnostics and tracing, Python exception causes, and
32 installed-wheel cases across both languages and both client types.

The same reviewer rechecked the fixes and returned **Ready**, with no reproducible
Critical, Important, or Minor findings. Final full-suite runs on that baseline
passed 648 Rust tests and 360 Python tests, with 12 opt-in public-broker tests
skipped. Raw Rust source chains, CLI exit codes, and Python exception categories
remain covered by the regression tests.

对公开前基线区间的独立评审复现了三处凭据泄漏：Debug 转义后的引号键／值、
Authorization 值中以逗号／分号分隔的参数，以及 URI 查询值内的标点。
回归测试在修复前失败，在公开前基线中修复后通过。覆盖共享脱敏器的幂等性、
CLI 诊断与 tracing、Python 异常原因链，以及两种语言、两类客户端的 32 项已安装 wheel 测试。

同一评审者复核修复后给出 **Ready**，无可复现的 Critical、Important 或 Minor 问题。
该基线最终全量验证通过 Rust 648 项、Python 360 项，12 项公共 broker 测试按默认设置跳过。
回归测试同时验证原始 Rust 原因链、CLI 退出码和 Python 异常类别。

## Observed limitation / 观察到的限制

The local fast-forward integration was verified on 2026-12-11. The first Rust
build could not replace `target/debug/mqtt.exe` while the concurrent pytest broker
was running (`os error 5`). After pytest finished, the full Rust suite passed
648 tests; pytest passed 360 with 12 skips. No assertion failed in that attempt.
For concurrent rebuilds on Windows, pytest can use a separate built broker copy
through `MQTT_TEST_BROKER`.

2026-12-11 本地快进集成验证时，首次 Rust 构建因并行 pytest 的 broker 进程占用
`target/debug/mqtt.exe` 而无法替换文件（`os error 5`）。pytest 结束后全量 Rust 重跑
通过 648 项；pytest 通过 360 项、跳过 12 项。该次失败发生在构建阶段，没有断言失败。
Windows 上需并行重建时，可通过 `MQTT_TEST_BROKER` 为 pytest 指定已构建 broker 的独立副本。

An earlier full pytest run failed
`test_retain.py::test_retain_clear_with_empty_payload` with a stale retained value
(327 passed, 1 failed, 12 skipped). The isolated retained suite then passed 2/2,
and a fresh full run before the final redaction tests passed 328/12. The unchanged
test submits two publications and disconnects without waiting for publication
completion; no retain/send-path code was changed in this branch. The initial
failure remains recorded rather than inferred to be resolved by diagnostic changes.

一次全量 pytest 在 `test_retain.py::test_retain_clear_with_empty_payload` 读到旧保留值，
结果为 327 通过、1 失败、12 跳过；随后单独运行 retained 测试为 2/2 通过，再次全量运行
为 328 通过、12 跳过。该未改动测试连续提交两条发布后立即断开，没有等待发布完成；
本分支未修改 retain／发送路径。首次失败保留在记录中；最终包含脱敏回归测试的全量运行通过 360/12，
但不认定诊断变更修复了该原有时序问题。

These results cover this Windows environment and local brokers. They do not
establish fresh Python 3.9, free-threaded-interpreter, non-Windows, public-broker,
or reference-hardware performance results.

结果仅覆盖本 Windows 环境和本地 broker，不构成新的 Python 3.9、自由线程解释器、
非 Windows、公共 broker 或参考硬件性能验证。
