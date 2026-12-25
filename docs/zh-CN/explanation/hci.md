---
title: "人机交互评估"
lang: zh-CN
description: "CLI 与 Python 绑定的人体工学：错误信息、退出码、管道纪律、配置档案与终端显示。"
tags:
  - docs
status: new
---

## 人机交互评估

历史实测日期：2026-11-22。对象：`mqtt` CLI（clap 4）与 `pyrs_mqtt` Python 绑定。
方法：实跑子命令（help / 错误 / 退出码 / 输出纪律）+ 源码审计 + 缺陷修复验证。
接口说明按当前源码维护；历史测试结果不表示本次重新执行。候选验证范围见[发布验证记录](../history/releases.md)。

### 1. 命令人体工学（Command ergonomics）

- 顶层 `mqtt [OPTIONS] <COMMAND>`：broker / pub / sub / bench / config / auth-hash / completions / help。
  全局 `--lang auto|en|zh-CN` 选择帮助语言，命令／选项标识不变。
- 全局选项 `-u/--uri`、`-p/--profile`、`-q/--quiet`、`-v/--verbose`（可重复）。
  子命令 `--uri` 缺省回落全局 `-u`。
- `pub` 支持 `PAYLOAD` 位置参数 / `--stdin` / `--file` 三源；`--format raw|json|hex|base64`；
  `--prop k=v`（v5 用户属性）、`--wait`（QoS 1 等待 PUBACK，QoS 2 始终等待 PUBCOMP）、`--connect-timeout`。
- `sub` 支持 `--count N`（收 N 条即退）/ `--timeout S` / `--shared group`。
- `broker` 认证档案与 mTLS：`--auth-file <json>`（`{"users":[{"user","salt","iterations","hash"}]}`，
  由 `auth-hash` 生成；旧明文 `password` 条目会被拒绝；加载即 `require_auth=true`）、
  `--tls-client-ca <pem>`（要求客户端证书；无证书握手被拒）。
- `bench --generate`：随机 topic + 随机载荷（零新依赖 `Xorshift`），报告 `payload:` 行标注 `(random)`。

### 2. 错误信息（Error messages）

- 解析器帮助、参数错误、项目运行时说明与恢复提示采用已解析语言。
- 原记录中的 `error: unrecognized subcommand '...'`、`连接超时（10s）`、
  `invalid qos 9: must be 0, 1 or 2` 为历史混合语言样例，不是当前本地化输出契约。
- 系统／依赖错误原因保留原有措辞，展示时进行凭据脱敏；用户任意回调异常保持原有行为。

### 3. 退出码契约（0/1/2/3/4）

历史本地实测记录（公开前基线）：

| 情形 | 退出码 | 验证 |
|---|---|---|
| 成功 | 0 | ✅ |
| 一般错误（General） | 1 | ✅ |
| 参数错误（Usage/Uri/Topic/Filter/Protocol） | 2 | ✅ `--qos 9` → 2 |
| 连接失败（Connect） | 3 | ✅ 不可达 uri + `--connect-timeout 3` → 3（3s） |
| 协议错误（Protocol） | 4 | ✅（CONNACK 拒绝等） |

退出码由 `CliError` 与 CLI 的 `exit` 模块统一映射。

### 4. 管道纪律（stdout 仅业务数据）

- `pub` stdout 输出发布载荷（`--format` 控制），日志/状态全走 stderr；`--quiet` 零元信息。
- `sub` stdout 输出消息（topic/qos/retain 元信息由 `--format` 控制）。
- 实跑确认 stdout 纯净、日志在 stderr。

### 5. 配置档案（类 SSH config，TOML）

`mqtt config add|list|remove|use <profile>` 管理每用户 TOML 档案文件；`--profile` 按
类 SSH config 方式选择档案。CLI 客户端命令（`pub`、`sub`、`bench`）会应用档案 `uri` 以及
可选 `ca`、`cert`、`key` 与 `username` 字段（路径按当前工作目录解析）；命令行选项按字段
覆盖档案。详见[配置文件](../guides/configuration.md)。

### 6. Python 绑定 API 直觉（Paho 对齐）

`Client`（同步 `loop_start`/`loop_forever`/`on_message`）+ `AsyncClient`（原生 asyncio 协程）；
`connect/publish/subscribe/subscribe_many/unsubscribe/disconnect` 为可 await 协程，
`Events` 提供 `await next()` 与 `async for`；配置与回调访问器保持同步。两者共享
`Message{topic,payload,qos,retain,properties}`。同步桥接层用 `py.detach` 释放阻塞等待期间的 GIL，
asyncio 协程不跨 await 持有 GIL，回调调用时再附加解释器。
`await connect()` 等待后台引擎初始化，网络握手成功由 `on_connect` 通知；`await subscribe()`
等待对应的成功 SUBACK。仅关键字参数 `language="en"` 保存诊断语言快照，只读 `language`
返回解析后的选择。

### 7. 发现并修复的缺陷

| 缺陷 | 现象 | 修复 | 基线 |
|---|---|---|--- |
| 一次性 `pub`/`sub` 连不上 broker 挂死 | 不可达 URI 导致永久退避，oneshot 不返回，退出码 3 不可达；历史实测等待 60s 后被终止（143） | `conn.rs::wait_connected(events, secs)` 用 Tokio timeout 等待 `ClientEvent::Connected`；增加 `--connect-timeout`，默认 10 秒 | 公开前基线 |
| `--qos 9` 静默降级为 QoS 1 | `QoS::from_bits` 的 `& 0b11` 掩码将 9 变成 1，CLI 接受非法 QoS 并尝试连接 | `parse_qos` 先拒绝 `>2`，返回用法错误和退出码 2；增加 2 项单元测试 | 公开前基线 |

### 7b. 终端显示

`--color auto|always|never`（缺省 auto，TTY 检测；管道/重定向自动纯文本，stdout 纪律零影响）：

| 增强点 | 位置 | 行为 |
|---|---|---|
| 订阅业务行着色 | `sub` stdout | 主题加粗；QoS 色码（0 暗 / 1 绿 / 2 黄）；retain 黄色标记；仅 TTY+auto/always 生效 |
| broker 启动横幅 | `broker` stderr | 粗体标题 + `●` 监听项着色 |
| 生产安全告警着色 | `broker` stderr | 黄色 warning |
| bench 进度条 | `bench` stderr | `[####----]  50%  5.0s/10s` 原地刷新（`\\r`），青色 |
| bench P99 着色 | `bench` stdout | 达标（≤50ms）绿 / 超标红，仅 TTY |
| bench 投递率 | `bench` | 分母为 `published × fanout`，订阅者数量与每条消息的投递目标数分别统计 |
| 错误消息着色 | 全命令 stderr | 红色加粗（`CliError`→退出码不变） |

当前 `style.rs` 使用 `console` 统一颜色策略，`bench.rs` 使用 `indicatif` 显示进度，
`main.rs` 提供全局 `--color`。早期手写 ANSI 实现的历史记录为零新增依赖、4 项样式测试。

### 8. 剩余观察（非阻塞）

- `sub` 无 `--count`/`--timeout` 时为长驻监听。
- Python `Client`/`AsyncClient` 已暴露 `session_expiry_interval`、`receive_maximum`、
  `max_packet_size` 和 `topic_alias_max`；需在连接前配置，并选择 MQTT 5.0。
