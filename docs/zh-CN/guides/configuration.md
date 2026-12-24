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
命令行显式给出的 `--listen`、`--max-clients`、`--auth-file`、`--acl-file`、`--tls-cert`、
`--tls-key`、`--tls-client-ca` 与 `--publish-rate-limit-*` 会覆盖对应 TOML 字段。
非空的 `auth_file` 或 `--auth-file` 会启用 `require_auth`。配置在绑定任何监听器前校验。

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
# store_backend = { redb = "data.mqtt.redb" }  # 需启用 redb-store feature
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
| `overflow_policy` | `"disconnect"` | 慢消费者策略：`"disconnect"`、`"drop_new"` 或 `"drop_old"`。 |
| `connect_timeout` | `{ secs = 10, nanos = 0 }` | 从接受到准入（含认证）的时间预算。 |
| `receive_maximum` | `64` | 本端 MQTT 5 Receive Maximum；必须大于 0。 |
| `topic_alias_max` | `0` | 本端 MQTT 5 Topic Alias Maximum；0 关闭入站别名。 |
| `max_subscriptions` | `1024` | 每会话订阅上限；必须大于 0。 |
| `tls_cert`、`tls_key` | 省略 | `mqtts`／`wss` 服务端证书与私钥；须同时提供。 |
| `tls_client_ca` | 省略 | 双向 TLS 客户端 CA PEM；须配合证书／私钥使用。 |
| `require_auth` | `false` | 认证开关；生产安全配置必须启用。 |
| `auth_file` | 省略 | 哈希格式 `--auth-file` 凭据 JSON；非空路径会启用认证。 |
| `acl_file` | 省略 | 按主体配置发布／订阅权限的 ACL JSON。 |
| `expiry_sweep_interval` | `{ secs = 30, nanos = 0 }` | 后台会话／离线／保留消息过期清理周期；必须大于 0。 |
| `worker_threads` | `0` | Tokio 工作线程数；0 使用系统默认值；`--workers` 覆盖运行时线程数。 |
| `store_backend` | `"memory"` | `"memory"` 或 `{ redb = "path" }`；redb 需启用 `redb-store` feature。 |
| `publish_rate_limit_per_conn` | 省略 | 每连接入站 PUBLISH 限速（条/秒）；省略或 0 表示关闭。 |
| `publish_rate_limit_global` | 省略 | 全局入站 PUBLISH 限速（条/秒）；省略或 0 表示关闭。 |
| `allow_insecure_listener` | `false` | 库层监听守卫的显式豁免；CLI 在自身 `--production`／警告检查后设置它。 |

无效的资源上限、缺失服务端证书／私钥配对或不安全的 `--production` 配置都会在绑定任何监听器前失败。
凭据格式与生产守卫见[认证与 TLS](auth-tls.md)和[安全态势](../explanation/security-posture.md)。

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

| 字段 | 含义 |
| --- | --- |
| `default` | 未显式指定 URI 或 `--profile` 时使用的默认档案名。 |
| `profiles.<name>.name` | 条目内保存的档案名。 |
| `profiles.<name>.uri` | 应用到客户端命令的 MQTT 连接 URI。 |
| `profiles.<name>.ca` | 档案中保存的 CA 证书路径。 |
| `profiles.<name>.cert` | 档案中保存的客户端证书路径。 |
| `profiles.<name>.key` | 档案中保存的客户端私钥路径。 |
| `profiles.<name>.username` | 档案中保存的用户名。 |

对 `pub`、`sub`、`bench`，URI 优先级为：显式 `-u/--uri` → `-p/--profile` → `default` →
`mqtt://127.0.0.1:1883`。`broker`、`config`、`auth-hash` 与 `completions` 不解析档案 URI。

!!! note "档案元数据与应用行为"
    当前 CLI 客户端命令只应用档案中的 `uri`。可选字段 `ca`、`cert`、`key` 与 `username`
    仅作为档案元数据保存，不会自动应用为 TLS 或认证设置。自定义客户端 TLS 材料请使用
    Python 或 Rust 客户端 API；CLI 连接凭据通过 URI userinfo 传入。

### 相关

- [CLI 参考](cli.md)。
- [持久化指南](persistence.md)：broker `store_backend`。
- [认证与 TLS](auth-tls.md)。
