---
title: "配置文件"
lang: zh-CN
description: "查阅 broker TOML 字段、默认值、CLI 覆盖规则与 CLI 连接档案。"
tags:
  - docs
status: new
---

## 配置文件

`mqtt` 读取两套彼此独立的 TOML 配置：

- 通过 `mqtt broker --config <FILE>` 显式指定的 broker 配置文件。
- 由 `mqtt config` 管理的每用户客户端连接档案文件。

### Broker 配置

向 `mqtt broker` 传入 `--config broker.toml`。缺失字段采用 `BrokerConfig::default()`。
命令行显式给出的 `--listen`、`--max-clients`、`--max-packet-size`、`--topic-alias-max`、
`--auth-file`、`--acl-file`、`--tls-cert`、`--tls-key`、`--tls-client-ca`、
`--publish-rate-limit-*`、`--ops-listen`、`--ops-auth-token-file`、`--ops-tls-cert` 与
`--ops-tls-key` 会覆盖对应 TOML 字段。非空的 `auth_file` 或 `--auth-file` 会启用 `require_auth`。`[otlp]`
仅通过 TOML 配置。配置在绑定任何监听器前校验；未知字段（含嵌套 `[otlp]` 与
`listener_security` 表）会被拒绝。

持续时间字段必须使用包含 `secs` 和 `nanos` 的 TOML 内联表，不能写成整数。

```toml
listeners = ["mqtts://0.0.0.0:8883"]
max_clients = 50000
max_pending_connections = 128
outbound_queue = 1024
max_outbound_entries = 10000
outbound_queue_max_bytes = 67108864
offline_queue_max_entries = 10000
offline_queue_max_bytes = 67108864
will_outbox_max_entries = 10000
will_outbox_max_bytes = 67108864
retained_max_entries = 10000
retained_max_bytes = 67108864
overflow_policy = "disconnect"
connect_timeout = { secs = 10, nanos = 0 }
max_packet_size = 1048576
receive_maximum = 64
topic_alias_max = 0
max_subscriptions = 1024
expiry_sweep_interval = { secs = 30, nanos = 0 }
worker_threads = 0

tls_cert = "./certs/server.crt"
tls_key = "./certs/server.key"
tls_client_ca = "./certs/ca.crt"
auth_file = "./users.json"
acl_file = "./acl.json"
require_auth = true
# ops_listen = "127.0.0.1:9090"  # 启用 /metrics、/healthz、/readyz 与 /api/v1
# ops_auth_token_file = "./ops-token"  # Bearer 令牌保护全部运维路径
# ops_tls_cert = "./certs/ops.crt"  # 运维 HTTPS 证书与私钥对
# ops_tls_key = "./certs/ops.key"
# store_backend = { redb = "data.mqtt.redb" }  # 需启用 redb-store feature

# [otlp]  # 启动期原生 OTLP/HTTP protobuf 导出
# endpoint = "http://127.0.0.1:4318"
# service_name = "mqtt-rs"
# metrics = true
# logs = true
# traces = true
# export_interval = { secs = 10, nanos = 0 }
# timeout = { secs = 10, nanos = 0 }
# headers = { "authorization" = "Bearer <token>" }
# tls_ca = "./certs/otel-ca.pem"
```

| 字段 | 默认值 | 含义 |
| --- | --- | --- |
| `listeners` | `["mqtt://127.0.0.1:1883"]` | 监听 URI（`mqtt`、`mqtts`、`ws`、`wss`）；至少需要一项。 |
| `max_clients` | `50000` | 并发客户端上限；必须大于 0。 |
| `max_pending_connections` | `128` | 全局传输／MQTT 握手并发上限；必须大于 0。 |
| `outbound_queue` | `1024` | 每连接出站队列条目数；必须大于 0。 |
| `max_outbound_entries` | `10000` | 每 Session 持有的 QoS 交换上限；必须大于 0。 |
| `outbound_queue_max_bytes` | `67108864` | 投递队列与 Session 的字节预算；必须在 `1..=u32::MAX` 范围内。 |
| `offline_queue_max_entries` | `10000` | 每会话离线队列条目上限。 |
| `offline_queue_max_bytes` | `67108864` | 每会话离线队列字节上限。 |
| `will_outbox_max_entries` | `10000` | 全局遗嘱通知 outbox 条目上限（仅 redb）。 |
| `will_outbox_max_bytes` | `67108864` | 全局遗嘱通知 outbox 字节上限（仅 redb）。 |
| `retained_max_entries` | `10000` | 全局保留主题预算；0 表示关闭此维度限制。 |
| `retained_max_bytes` | `67108864` | 全局保留数据字节预算；0 表示关闭此维度限制。 |
| `overflow_policy` | `"disconnect"` | 慢消费者策略：`"disconnect"`、`"drop_new"` 或 `"drop_old"`（在线／存储队列淘汰最旧投递；单条超限消息仍拒绝）。 |
| `connect_timeout` | `{ secs = 10, nanos = 0 }` | 从接受到准入（含认证）的时间预算。 |
| `max_packet_size` | `1048576` | 入站完整 MQTT 报文最大字节数（默认 1 MiB）；必须大于 0。限制初始 CONNECT／认证及后续报文，并在 MQTT 5 CONNACK 中声明。 |
| `receive_maximum` | `64` | 本端 MQTT 5 Receive Maximum；必须大于 0。 |
| `topic_alias_max` | `0` | 本端 MQTT 5 Topic Alias Maximum；0 关闭入站别名；可由 `--topic-alias-max` 覆盖。 |
| `max_subscriptions` | `1024` | 每会话订阅上限；必须大于 0。 |
| `tls_cert`、`tls_key` | 省略 | `mqtts`／`wss` 服务端证书与私钥；须同时提供。 |
| `tls_client_ca` | 省略 | 双向 TLS 客户端 CA PEM；须配合证书／私钥使用。 |
| `require_auth` | `false` | 认证开关；生产安全配置必须启用。 |
| `auth_file` | 省略 | 哈希格式 `--auth-file` 凭据 JSON；非空路径会启用认证；用户名与可选 `groups` 必须非空、无首尾空白且不重复。 |
| `acl_file` | 省略 | 包含 `principals` 与/或 `groups` 规则的全局 ACL JSON；支持 `allowlist`（默认）与 `denylist` 模式，拒绝规则优先。 |
| `listener_security` | 省略 | 按监听器 URI 索引的认证／TLS 覆盖表（`require_auth`、`auth_file`、`tls_cert`、`tls_key`、`tls_client_ca`）；未设字段继承全局值，ACL 始终全局。 |
| `expiry_sweep_interval` | `{ secs = 30, nanos = 0 }` | 后台会话／离线／保留消息过期清理周期；必须大于 0。 |
| `worker_threads` | `0` | Tokio 工作线程数；0 使用系统默认值；`--workers` 覆盖运行时线程数。 |
| `store_backend` | `"memory"` | `"memory"` 或 `{ redb = "path" }`；redb 需启用 `redb-store` feature。 |
| `publish_rate_limit_per_conn` | 省略 | 每连接入站 PUBLISH 限速（条/秒）；省略或 0 表示关闭。 |
| `publish_rate_limit_global` | 省略 | 全局入站 PUBLISH 限速（条/秒）；省略或 0 表示关闭。 |
| `ops_listen` | 省略 | 可选运维监听地址（`IP:port`），提供 `/metrics`、`/healthz`、`/readyz` 与需认证的 `/api/v1/*`；启用时会安装 metrics 记录器。 |
| `ops_auth_token_file` | 省略 | Bearer 令牌文件；设置后所有运维路径要求 `Authorization: Bearer <token>`；未配置令牌时管理 API 关闭。 |
| `ops_tls_cert`、`ops_tls_key` | 省略 | 运维 HTTPS 证书与私钥路径；须同时提供。 |
| `otlp` | 省略 | 可选原生 OTLP/HTTP protobuf 导出表（`endpoint`、`service_name`、`metrics`/`logs`/`traces`、`export_interval`、`timeout`、`headers`、`tls_ca`）；默认关闭且为启动期配置。 |
| `allow_insecure_listener` | `false` | 库层监听守卫的显式豁免；CLI 在自身 `--production`／警告检查后设置它。 |

无效的资源上限、缺失服务端证书／私钥配对、无效 OTLP 字段、不可读 OTLP CA 材料、
无效或缺失的运维令牌文件、无效运维 TLS 材料、无法绑定的运维端口或不安全的
`--production` 配置都会在 MQTT 监听器开始服务前失败。启用 `ops_listen`／`--ops-listen`
或 OTLP 指标时，即使未提供 `--metrics` 也会安装 `SnapshotRecorder`；`--metrics` 单独
使用仍只保留周期日志快照，不启动 HTTP。运维端点默认关闭；配置令牌后保护全部路径并启用
管理 API；`--production` 要求非回环运维地址同时具备令牌与 HTTPS。详见[运维指南](operations.md)、
[认证与 TLS](auth-tls.md)、[CLI](cli.md)和[安全态势](../explanation/security-posture.md)。

仅认证、ACL 与 TLS 策略字段可热重载：生效配置引用的全局与监听器
`auth_file`/`acl_file`/`tls_*`、`require_auth` 与 `listener_security`。变更经完整原子
校验，失败时保留当前策略。监听绑定及其他启动期字段（含 `max_packet_size`、
`receive_maximum`、`topic_alias_max` 在内的资源／协议上限、存储、工作线程、限速、
`ops_*` 与 `[otlp]`）修改后需重启；重载会拒绝这些变更并保留当前生效策略。

#### 认证组与 ACL 角色

认证文件用户条目支持可选 `"groups": ["ops", "dev"]` 数组；组名须非空、无首尾空白且
不重复。自定义 `Authenticator` 可通过 `identity_groups` 返回组。ACL 文件同时支持主体与
用户组条目：

```json
{
  "principals": [
    {"principal": "alice", "publish": ["sensors/alice/#"], "subscribe": ["sensors/alice/+"]}
  ],
  "groups": [
    {
      "group": "ops",
      "publish": ["shared/#"],
      "subscribe": ["shared/#"],
      "deny_publish": ["shared/secret/#"],
      "deny_subscribe": ["shared/secret/#"]
    }
  ]
}
```

主体与所有匹配组的规则合并；任意匹配的 `deny_*` 规则优先。缺失身份、未知组、重复名称、
畸形过滤器、未知字段与无效模式均按拒绝处理。`allowlist` 需要显式匹配的允许规则；
`denylist` 仅在身份匹配至少一个主体或组条目时允许未命中操作。共享订阅与 `$` 主题隔离
沿用与仅主体 ACL 相同的过滤器覆盖规则。

### CLI 连接档案

`mqtt config` 在每用户 TOML 文件中管理客户端连接档案。路径按以下顺序取第一个可用项：

1. `MQTT_CLI_HOME`，其值直接作为 TOML 文件路径。
2. `%USERPROFILE%/.mqtt/cli.toml`。
3. 当前目录下的 `.mqtt-cli.toml`。

```bash
mqtt config add dev --uri mqtt://127.0.0.1:1883 --username alice --ca ./ca.pem
mqtt config use dev
mqtt config list
mqtt config remove dev
```

`config add` 新增或替换命名档案；`use` 设置顶层 `default`；`list` 输出 TOML 文件内容；
`remove` 删除该档案，若其为 `default` 则一并清除。生成格式如下：

```toml
default = "dev"

[profiles.dev]
name = "dev"
uri = "mqtt://127.0.0.1:1883"
username = "alice"
ca = "./ca.pem"
# cert = "./client.crt"
# key = "./client.key"
```

加载档案文件时，未知顶层字段或档案字段会被拒绝。

| 字段 | 含义 |
| --- | --- |
| `default` | 未显式指定 URI 或 `--profile` 时使用的默认档案名。 |
| `profiles.<name>.name` | 条目内保存的档案名。 |
| `profiles.<name>.uri` | 应用到客户端命令的 MQTT 连接 URI。 |
| `profiles.<name>.ca` | 客户端 TLS 信任根 CA 证书路径（按当前工作目录解析）。 |
| `profiles.<name>.cert` | 双向 TLS 客户端证书路径；必须与 `key` 配对。 |
| `profiles.<name>.key` | 双向 TLS 客户端私钥路径；必须与 `cert` 配对。 |
| `profiles.<name>.username` | 生效 URI 不含 userinfo 时应用的用户名（无密码显式用户名）。 |

对 `pub`、`sub`、`bench`，连接选择规则如下：

- 显式 `-u/--uri` 且无 `-p/--profile` 时跳过档案加载（包括默认档案），只使用显式 URI
  与命令行 TLS／用户名选项。
- 显式 `-p/--profile NAME` 要求该档案存在；其 `ca`、`cert`、`key` 与 `username` 作为
  默认值应用，`-u/--uri` 只覆盖档案 URI，命令行 TLS／用户名参数按字段覆盖档案字段。
- 既无 `-u` 也无 `-p` 时，若配置了默认档案则应用它；否则使用
  `mqtt://127.0.0.1:1883` 且无档案元数据。
- 档案 `ca`/`cert`/`key` 路径按当前工作目录解析。命令行参数在连接前读取文件；
  只提供 `--cert` 或 `--key` 之一时以参数错误 2 退出。
- URI userinfo 凭据优先于档案 `username`；仅当生效 URI 无 userinfo 时才应用档案
  用户名。显式 `--username` 遵循客户端“显式凭据覆盖整个 URI 凭据对”的规则。

`broker`、`config`、`auth-hash` 与 `completions` 不解析档案 URI 或字段。

### 相关

- [CLI 参考](cli.md)。
- [持久化指南](persistence.md)：broker `store_backend`。
- [认证与 TLS](auth-tls.md)。
