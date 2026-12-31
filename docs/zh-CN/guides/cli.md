---
title: "命令行工具"
lang: zh-CN
description: "使用 mqtt CLI 的 broker、pub、sub、bench、config、auth-hash、completions 与语言选择。"
tags:
  - docs
status: new
---

## 命令行工具

`mqtt` 顶层与全部子命令。实跑 `--help` 为准；本页为速查。
可用 `mqtt --lang zh-CN <command> --help` 查阅完整中文帮助；下方为说明性速查，不是捕获的帮助输出。

### 顶层

```text
Usage: mqtt [OPTIONS] <COMMAND>

Commands: broker  pub  sub  bench  config  auth-hash  completions

全局选项：
  -u, --uri <URI>       全局连接 URI（子命令未给 --uri 时用）
  -p, --profile <NAME>  配置档案名（类 SSH config）
  -q, --quiet           静默：stderr 零元信息
  -v, --verbose...      详细日志（可重复）
      --color <COLOR>   auto（仅 TTY）/ always / never；NO_COLOR/TERM=dumb 一律禁用
      --lang <LANG>     auto / en / zh-CN；优先级见本地化参考
```

退出码：`0` 成功 / `1` 一般错误 / `2` 参数错误 / `3` 连接失败 / `4` 协议错误。
broker TOML 字段与 CLI 连接档案见[配置文件](configuration.md)。

### 客户端连接选项

除全局 `-u`/`-p` 外，`pub`、`sub`、`bench` 还接受 `--ca <FILE>`、`--cert <FILE>`、
`--key <FILE>` 与 `--username <NAME>`。`--ca` 为 `mqtts://`/`wss://` 提供自定义信任根；
`--cert` 与 `--key` 启用双向 TLS，必须同时提供（缺少配对时在连接前以参数错误 2 退出）。
TLS 材料不可读会在连接前失败；stdout 保持为空，诊断输出到 stderr。

连接档案解析规则：

- 显式 `-p NAME` 加载该档案（必须存在）；`-u URI` 仅覆盖档案 URI，其 `ca`、`cert`、
  `key` 与 `username` 仍作为默认值应用。
- 显式 `-u URI` 且无 `-p` 时跳过档案加载（包括默认档案）。
- 既无 `-u` 也无 `-p` 时，若配置了默认档案则应用它；否则使用
  `mqtt://127.0.0.1:1883` 且无档案元数据。
- 命令行 TLS／用户名参数按字段覆盖档案字段；档案中的 TLS 路径按当前工作目录解析。
- 生效 URI 含 userinfo 时，URI 凭据优先于档案 `username`；仅当 URI 无 userinfo 时，
  档案 `username` 才作为无密码显式用户名应用。显式 `--username` 遵循客户端“显式凭据
  覆盖整个 URI 凭据对”的规则。
- `bench --processes > 1` 将解析后的 URI、TLS 路径与用户名传给工作进程。

### 诊断显示

项目拥有的已知错误按 Rust 类型变体选择消息，并在 CLI 边界本地化；编解码、会话、传输、TLS、
broker 与协议详情不通过解析英文 `Display` 文本来决定翻译。操作系统和依赖错误仍保留在内部
`source()` 原因链中；写入 stderr 时，动态文本作为单独的凭据脱敏详情显示，不伪装成已翻译的
catalog 文本。URI 用户信息以及 password/token/secret/API-key 关联值会被隐藏。

原始原因链仍可在进程内检查；认证、ACL、增强认证、载荷与挑战数据仍按设计保持通用或私密。
这些显示规则不改变 MQTT 原因码、退出码、stdout 业务数据或 stderr 路由。

### `broker`

启动 broker。`--listen` 可重复（多端口/多协议）；`mqtt://`/`mqtts://`/`ws://`/`wss://`。

| 选项 | 说明 |
|---|---|
| `--listen <URL>` | 监听地址（可重复） |
| `--tls-cert / --tls-key` | 服务端证书/私钥（mqtts/wss） |
| `--tls-client-ca <PEM>` | mTLS：要求客户端出示已验证证书的 CA |
| `--auth-file <JSON>` | 认证档案 `{users:[{user,salt,iterations,hash,groups?}]}`（加盐哈希，经 `mqtt auth-hash` 生成），加载即 `require_auth=true` |
| `--acl-file <JSON>` | principal 与用户组（`groups`）发布/订阅授权规则，覆盖 TOML `acl_file` |
| `--production` | 绑定前拒绝缺少认证/ACL 来源、监听不安全或非回环运维配置不安全的配置 |
| `--config <TOML>` | 配置文件（`BrokerConfig`）；CLI 认证/ACL 路径覆盖 TOML |
| `--max-clients <N>` | 最大并发客户端数 |
| `--max-packet-size <BYTES>` | 入站完整 MQTT 报文的最大字节数（默认 1048576）；覆盖 TOML；0 在绑定前拒绝 |
| `--topic-alias-max <MAX>` | 本端 MQTT 5 Topic Alias Maximum（`0`..`65535`）；0 关闭入站别名；覆盖 TOML |
| `--workers <N>` | Tokio 工作线程数；默认取配置 `worker_threads`，0 使用系统默认值 |
| `--metrics` | 安装 metrics 记录器，使 `mqtt_*` 计数与量表可观测（仅周期日志快照，不启动 HTTP） |
| `--metrics-interval <SECONDS>` | metrics 快照日志间隔秒数（需配合 `--metrics`） |
| `--ops-listen <ADDR>` | 可选 HTTP(S) 运维监听地址（`IP:port`），提供 `/metrics`、`/healthz`、`/readyz` 与 `/api/v1/*`；覆盖 TOML 并自动安装 metrics 记录器 |
| `--ops-auth-token-file <FILE>` | 保护全部运维路径并启用管理 API 的 Bearer 令牌文件；覆盖 TOML |
| `--ops-tls-cert <FILE>` | 运维 HTTPS 证书文件；需配合 `--ops-tls-key`；覆盖 TOML |
| `--ops-tls-key <FILE>` | 运维 HTTPS 私钥文件；需配合 `--ops-tls-cert`；覆盖 TOML |
| `--publish-rate-limit-per-conn <RATE>` | 每连接入站 PUBLISH 限速（条/秒）；0 或省略表示关闭 |
| `--publish-rate-limit-global <RATE>` | 全局入站 PUBLISH 限速（条/秒）；0 或省略表示关闭 |

`--production` 要求启用 `require_auth`、配置 `auth_file` 与 `acl_file`、至少一个监听器，且
所有监听器均为回环明文或具有证书/私钥路径的 TLS。每个监听器单独检查；即便另有 TLS，外网
明文监听也会被拒绝。配置认证文件会启用 `require_auth`；若已启用 `require_auth` 但没有认证文件则报错。
认证仅验证凭据，不授予主题访问权限。认证档案须为 `mqtt auth-hash` 生成的加盐迭代 SHA-256
条目；可带 `groups` 数组参与用户组 ACL；加载时含明文 `password` 的旧条目会被拒绝。
`--production` 还要求非回环 `ops_listen` 同时配置运维令牌文件与 HTTPS 证书/私钥对。

`--ops-listen <ADDR>`（或 TOML `ops_listen`）启动可选 HTTP/HTTPS 运维端点，无需同时提供
`--metrics`；绑定、令牌或 TLS 失败会在 MQTT 监听器开始服务前退出。端点包括
`GET/HEAD /metrics`（Prometheus 文本 `text/plain; version=0.0.4; charset=utf-8`，含带标签
`mqtt_*` 序列与 `$SYS` 计数）、`GET/HEAD /healthz`（200 `ok`）、`GET/HEAD /readyz`
（运行中 200，关闭后 503），以及需认证的 `/api/v1/clients`、`/api/v1/sessions` 与
`/api/v1/retained` 管理 API。配置 `--ops-auth-token-file` 后所有路径要求
`Authorization: Bearer <token>`；未配置令牌时管理路由返回 `403`，只读基线保持兼容。
`--ops-tls-cert/--ops-tls-key` 提供 HTTPS。详见[运维指南](operations.md)、
[配置](configuration.md)、[`$SYS`](sys-topic.md)与[架构](../explanation/architecture.md#_5)。

`SIGINT`（`Ctrl-C`）以及 Unix 上的 `SIGTERM` 会触发 Broker 优雅关闭：停止接受新连接、
排空活动连接、停止后台重载／指标任务，并在有界超时内刷新 OTLP 缓冲。

### `pub`

发布。载荷三源：位置参数 `TOPIC [PAYLOAD]`、`--stdin`、`--file`；`--format raw|json|hex|base64`；
`--prop k=v` 设置可重复的 v5 用户属性，`--retain` 保留消息，`--qos 0|1|2` 选择服务质量。
`--protocol-version 3.1|3.1.1|5.0` 选择 MQTT 版本（默认 3.1.1）。QoS 1 仅在指定 `--wait` 时等待 PUBACK。
QoS 2 收到成功的 PUBREC 后始终发送 PUBREL，收到 PUBCOMP 后才报告成功。
确认期限默认 30 秒，可用 `--wait --ack-timeout <S>` 设置正数秒。首次连接后的提交、网络写入、断线及自动重连均计入期限。
QoS 1 未指定 `--wait` 时，消息仅进入内存离线队列会以 3 退出，进程结束后无法保证重放。
发布被拒绝时以 4 退出，确认超时以 3 退出，此时无法确定投递结果。

```text
mqtt pub <TOPIC> [PAYLOAD] [--qos N] [--retain] [--stdin|--file F]
           [--format raw|json|hex|base64] [--prop K=V] [--wait]
           [--ack-timeout S] [--protocol-version 3.1|3.1.1|5.0]
           [--ca F] [--cert F] [--key F] [--username NAME]
```

### `sub`

重连后在原期限内恢复全部过滤器。等待 SUBACK 期间持续消费客户端事件，保留消息突发超过事件队列容量时不会阻塞订阅建立。事件流关闭以 3 退出，订阅被拒绝以 4 退出。

订阅。多过滤器；`--qos`；`--count N`（收 N 条即退）；`--timeout S`（到期退出 0）；
`--shared <GROUP>`（`$share/group/...`）；`--format raw|json|hex|base64`；`--client-id`。

```text
mqtt sub [FILTERS]... [--qos N] [--count N] [--timeout S] [--shared GROUP] [--format FMT]
         [--ca F] [--cert F] [--key F] [--username NAME]
```

### `bench`

压测详见[基准测试](../performance/benchmarks.md)。

```text
mqtt bench [--connections N] [--subscribers N] [--fanout N] [--rate N] [--duration S]
            [--qos N] [--payload-size N] [--processes N] [--generate] [--e2e]
            [--ca F] [--cert F] [--key F] [--username NAME]
```

正的 `--subscribers` 设置订阅者数；否则正的 `--fanout` 设置订阅者数；否则取
`--connections`。每个订阅者都会收到每条发布，因此有效 fanout 等于订阅者数；同时指定
不等的正 `--subscribers` 与 `--fanout` 时，命令在连接或派发工作进程前以退出码 2 拒绝。
`--rate 0` 保持客户端连接但不发布（`--subscribers 0 --fanout 0` 表示仅保持连接）；
`--e2e` 通过载荷内嵌时间戳测量接收端观测到的 QoS 1 端到端延迟，要求 `--qos 1`、
`--processes 1` 且 `--payload-size` 至少 8 字节。
订阅者建立与重连等待期间持续消费客户端事件，就绪前的保留消息不计入压测计数，
避免大量保留消息突发阻塞 SUBACK 处理。

### `config`

配置档案（类 SSH config，TOML）：`add|list|remove|use`。

```text
mqtt config add <profile> --uri <URI>     # 新增/更新档案
mqtt config list | remove <profile> | use <profile>
```

`add` 新增／更新档案，`list` 输出配置，`remove` 删除，`use` 设为默认；`add` 还接受可选的
`--ca`、`--cert`、`--key` 与 `--username` 字段并写入档案，选择该档案时由 `pub`、`sub`、
`bench` 自动应用。档案键及 TOML 输出不翻译。路径、字段优先级与 TLS 行为见[配置文件](configuration.md)。

### `auth-hash`

`mqtt auth-hash <USER> <PASSWORD> [--iterations N]` 在 stdout 输出一条加盐迭代
SHA-256 凭据 JSON，可直接放入认证档案的 `users` 数组。`--iterations` 默认 `100000`，且必须至少为 1。
密码仅用于推导存储哈希；避免将生产密钥留在 shell 历史或进程日志中。
用户名必须非空且不带首尾空白，与认证档案加载校验一致；无效用户名以退出码 2 结束，
且不输出条目。

### `completions`

Shell 补全（写 stdout，零日志污染）：`mqtt completions bash|zsh|fish|powershell`。
描述采用所选语言，命令／选项标识与 shell 语法不变。

压测机器报告的标签与数值在两种语言下保持一致。语言选择不改变退出码与输出流契约。

### 相关

- [快速开始](../quick-start.md)。
- [认证与 TLS](auth-tls.md)。
- [本地化](../api/localization.md)。
