---
title: "安全态势"
lang: zh-CN
description: "同类产品历史问题对照、已检查的解析边界、运维默认值与供应链防护。"
tags:
  - docs
status: new
---

## 安全态势

> 本页保留 2026-11 的同类问题对照，并说明本项目已检查的防护与配置边界。
> 表中 GHSA 编号沿用历史记录的缩写，不是完整公告索引；决策背景见 ADR-0015。

### 结论速览

本项目在协议核心使用 Rust 所有权、禁止本地 unsafe、`Bytes` 边界检查、显式错误返回和有界队列。
这些措施与下列回归测试只说明已检查路径的防护，不构成无漏洞或无泄漏保证，也不覆盖依赖中的实现。
默认 broker 不要求认证，生产部署须显式配置认证、授权和 TLS，见下方运维清单。

### 逐产品对照

#### mosquitto（7 advisories）

| 同类 issue | 编号 | 严重 | 我们姿态 |
|---|---|---|---|
| 未初始化堆读（Will payload len 截断→堆泄漏） | GHSA-6hx2 | 中 | **已检查路径**：payload 长度经 `take(len)` 边界检查，不足时返回 `Truncated` |
| 未检查返回→任意密码通过 | GHSA-878w | 高 | **实现边界**：认证器返回 `AuthResult`，broker 按结果接受、继续认证或拒绝连接 |
| WS 监听未认证 RCE | GHSA-6j8m | 严重 | **无对应命令面**：WS/WSS 已实现 `Listener::Ws/Wss` 与 MQTT 子协议校验；无可执行命令/脚本，认证遵循 broker 配置 |
| PROXY v2 TLV 注入 bypass TLS/cert | GHSA-m6rg | 低 | **不适用**：未实现 PROXY protocol（非 v1 范围）；TLS 走 rustls 标准校验，无 TLV 注入面 |
| Will Delay 未生效 | GHSA-5vjv | 低 | **已实现**：`WillDelayInterval`（`actor.rs:368/929`，v5，测 `will_delay_v3_always_zero`） |
| mosquitto_ctrl 恶意 $CONTROL 崩溃（×2） | GHSA-cp35/c9wr | 中 | **不适用**：未实现 $CONTROL 私有扩展；报文校验另有 codec 测试与 fuzz 入口 |

#### EMQX（2 advisories）

| 同类 issue | 编号 | 严重 | 我们姿态 |
|---|---|---|---|
| eMudhra 根证书（CA 供应链） | GHSA-qxwr | 中 | **不适用**：无 eMudhra 依赖；rustls CA 由客户端/运维自选 |
| 插件权限放大 admin 键→RCE | GHSA-cp9x | 中 | **不适用**：无插件系统、无 admin API（单机引擎，非目标） |

#### NanoMQ（22 advisories，page 1 十项）

| 同类 issue | 编号 | 严重 | 我们姿态 |
|---|---|---|---|
| 堆越界 `nmq_subinfo_decode` SUBSCRIBE | GHSA-pf97 | 高 | **已检查路径**：`Bytes` 长度不足时返回 `Truncated` |
| `basic_authorize` 短 base64 token 堆下溢 | GHSA-cgxg | 高 | **实现差异**：认证由 `Authenticator` 处理，核心不解析此类 base64 token |
| 畸形 SUBSCRIBE 接受→ASAN OOB 读 | GHSA-w4xh | 中 | **已检查路径**：非法字段返回 `Malformed`；测试和 fuzz 覆盖部分畸形输入 |
| 内存泄漏 0.24.11 | GHSA-wxff | 中 | **实现差异**：消息与会话由 Rust 值类型管理；长期 RSS／泄漏仍需浸泡验证 |
| session restore 空指针崩溃 | GHSA-q36f | 中 | **实现差异**：会话恢复使用 `StoredSession` 值类型，不复用该 C 结构体恢复路径 |
| QUIC dialer 类型混淆 | GHSA-9fgw | 中 | **不适用**：无 QUIC（预留接缝，未实现） |
| REST API properties_parse 空指针 | GHSA-qq2v | 中 | **不适用**：无 REST API（单机引擎，非目标） |
| v5 CONNECT 解码空指针 | GHSA-52qr | 低 | **实现差异**：此解码路径使用 Rust 值类型与错误返回 |
| **v5 property 解析 O(N²) DoS** | GHSA-6mwg | 低 | **已核对算法与回归测试**，见下方代码证据 1 |
| **UNSUBSCRIBE 解码死循环 DoS** | GHSA-m7mp | 低 | **已核对循环边界**，见下方代码证据 2 |

#### 客户端安全边界

客户端需单独检查 TLS 信任、重连、回调与离线缓存，不能仅由 broker 侧测试推断安全性。

| 同类 issue | 我们姿态 |
|---|---|
| TLS 证书信任配置 | TLS 连接使用 rustls 校验证书；信任库来自显式配置的 CA，未配置时为空，握手不会自动跳过校验 |
| 重连资源控制 | 指数退避 + 抖动 + 可配置上限 |
| 回调阻塞 / 异常传播 | `mqtt-py` 阻塞等待经 `Python::detach` 释放 GIL，回调异常在桥接层处理 |
| 离线 QoS1/2 缓存上限 | 有界 VecDeque 与字节上限，默认 10000 条／64MiB，并配置溢出策略 |
| 跨任务访问会话 | `Session` 由驱动任务持有，命令与事件经 channel 传递；Python 回调槽位另有同步保护 |

### 已检查的解析边界（代码证据）

1. **O(N²) v5 property 解析（NanoMQ GHSA-6mwg）**：`Properties`（`properties.rs:216`）用 `Vec`；
   `insert`（:231）仅对**非多值** id 做 `.any()` 重复扫描（`!id.allows_multiple()` 门）。
   **UserProperty / SubscriptionIdentifier `allows_multiple()==true` → 短路跳过扫描、只 `push` O(1)**。
   故 N 个 user property 解码 = **O(N)**（非多值种类上界常量 ~25）。NanoMQ 的 O(N²) 是其 C 实现每次
   insert 都线性 find（含 user property）。**回归测试**：`insert_multiple_is_linear_not_quadratic`
   （proto）+ `decode_connect_1000_user_properties_ok` / `decode_properties_linear_not_quadratic`（codec）。
2. **解码死循环（NanoMQ GHSA-m7mp）**：`decode_properties`（`decode.rs:261`）`while !p.is_empty()`
   每 iter 读 1 个 id（`advance(1)`）+ 值（`take_*`），`p` 为有界切片（:259 `take(len)`）→ **必终止**；
   `take_varint`（:358）有界 4 字节。无 unbounded 循环。

### 运维项：默认配置与生产收紧

默认配置适合本地开发，不能直接等同于生产配置：

- `BrokerConfig` 默认 `require_auth=false`（allow-all 认证，仅 dev），且默认监听为回环
  `mqtt://127.0.0.1:1883`——库默认配置不再暴露外网明文端口。
- `mqtt://`／`ws://` 为明文；`mqtts://`／`wss://` 使用 TLS。未配置自定义 CA 时按内置 Mozilla 根证书校验，
  自定义 CA 整体替换该信任库，证书校验从不关闭。

本仓通过以下守卫提示不安全的 broker 配置：

- `BrokerConfig::is_production_safe()` 要求启用 `require_auth`、配置认证与 ACL 文件、至少一个
  监听器，且每个监听器必须为回环明文或带证书/私钥路径的 TLS。各监听器独立检查，因此 TLS
  不会使另一个外网明文监听变安全。CLI 默认在 stderr 提示；启用 `--production` 后，不安全配置
  会在绑定监听器前被拒绝。
- 库入口 `accept_loop`／`accept_loop_tls` 施加同一守卫：非 production-safe 配置会返回
  `BrokerError::UnsafeListener`，除非置 `BrokerConfig.allow_insecure_listener`（仅限本地开发
  与测试）；CLI 在其（已警告的）开发路径自行置位。
- 可选运维端点（`ops_listen`／`--ops-listen`）默认关闭。配置 `ops_auth_token_file` 后所有
  路径要求常量时间 Bearer 认证，并启用 `/api/v1` 管理 API；未配置令牌时管理路由返回
  `403 management_disabled`。`ops_tls_cert`/`ops_tls_key` 提供 HTTPS。`--production` 下
  非回环运维地址必须同时配置令牌与 TLS。令牌/Authorization 值与 OTLP header 值不会写入
  日志；管理响应不返回保留载荷或内部存储错误详情。
- 原生 OTLP 导出（`[otlp]`）需显式启用且为启动期配置。HTTPS 使用内置根证书或配置的
  `tls_ca` 校验证书（无跳过校验选项）；header 在 Debug/诊断中脱敏；捕获的日志/span 过滤
  类凭据字段并使用有界队列，导出失败不阻塞 broker 流量或健康检查。
- 认证文件可带可选 `groups`；ACL 文件合并主体与用户组规则且拒绝优先。缺失身份、未知组、
  非法/重复名称与过滤器、未知字段均 fail-closed。自定义 `Authenticator::identity_groups`
  为外部后端提供组；`BrokerSharedBuilder::auth`/`.acl`/`.listener_auth` 注入优先于文件配置、
  重载后保留，并计入库级守卫的认证/ACL 来源（自定义 trait 实现仍是受信应用代码）。
- CLI 与 broker 原子热重载 TOML 及全部引用的认证/ACL/TLS 依赖文件内容：完整校验后才切换
  策略/TLS acceptor；任何无效/缺失文件都完整保留上一个有效策略，后续内容变化会自动重试。
  已有连接保留其捕获的认证/ACL/TLS 策略。

CLI 对外监听应使用 `--auth-file`、`--acl-file` 和 TLS，并启用 `--production`。回环监听可使用明文。
基于文件的 CLI 守卫检查声明的文件、监听与运维配置；库构造器还可显式注入 Rust 认证/ACL 来源。

认证与 mTLS 开关及历史测试证据：

- `--auth-file <json>`：保存加盐迭代 SHA-256 凭据（`{"users":[{"user","salt","iterations","hash","groups"?}]}`，
  由 `mqtt auth-hash` 生成），加载时含明文 `password` 的旧条目，以及为空、带首尾空白、重复或非法的用户名与
  组名都会被拒绝（`AuthFileLegacyPlaintext`、`AuthFileInvalidUser`、`AuthFileDuplicateUser`、
  `AuthFileInvalidGroup`）；
  CLI 加载即置 `require_auth=true`（broker 内部 `BrokerShared.auth` = `UserListAuth`）；
  无凭据/错凭据 → v5 `NotAuthorized` / v3 `BadUserNamePassword`。认证档案须 `chmod 600` 并勿入仓库/日志；
  `auth-hash` 以命令行参数接收密码，避免将生产密钥留在 shell 历史中。
- `--acl-file <json>`：格式包含 `principals` 与/或 `groups` 条目。例如
  `{"principals":[{"principal":"alice","publish":["sensors/#"],"subscribe":["sensors/+"]}]}`
  授予主体权限，而
  `{"groups":[{"group":"ops","publish":["shared/#"],"deny_publish":["shared/secret/#"]}]}`
  为用户组授予规则并带显式拒绝。
  principal 与认证用户名精确匹配，所有匹配的身份组规则合并；任一拒绝规则命中即拒绝，既无
  主体条目也无匹配组的身份始终拒绝。发布按 MQTT 过滤器匹配；订阅授权也是 MQTT 过滤器，
  按覆盖关系判定：请求匹配的主题必须全部被授权过滤器匹配，字符串相等仍允许。例如
  `sensors/#` 允许订阅 `sensors/+` 或 `sensors/room1/#`，不允许订阅 `#`；首层通配符不覆盖
  `$` 主题；有效的 `$share/<group>/<filter>` 请求按 `<filter>` 检查。缺少或未覆盖的授权
  默认拒绝。认证本身不授予主题权限；ACL 文件也应防止未授权修改。
- `--tls-client-ca <pem>`：mTLS——broker 要求客户端出示由该 CA 签发且校验通过的证书
  （rustls `WebPkiClientVerifier` 默认 Deny 匿名客户端）；无/错证书在 TLS 握手阶段被拒。
- 证据：`crates/mqtt-broker/tests/integration.rs::auth_file_accepts_valid_credentials` /
  `auth_file_rejects_unauthenticated_connect`、`injected_listener_auth_resolves_groups_and_enforces_group_acl`、
  `reload_changes_new_connections_while_existing_connection_keeps_captured_policy`；
  `crates/mqtt-broker/src/acl_file/tests.rs`、`crates/mqtt-broker/src/auth_file/tests.rs`、
  `crates/mqtt-broker/tests/ops_http.rs`、`crates/mqtt-cli/tests/{ops,reload,observability}.rs`；
  `crates/mqtt-py/tests/test_tls.py`（4 用例，含无 client cert 零投递）。

### 供应链与发布签名

- 发布产物由 `SHA256SUMS` 覆盖（全部产物 + `release-manifest.json`，不含自身），
  由 `package_release.py verify` 校验。
- `package_release.py sign` 在 `SHA256SUMS` 与 `release-manifest.json` 旁补一份 ed25519
  签名（`<file>.sig`，内嵌签名公钥）。被签的校验和文件间接覆盖其余全部产物。
- 信任锚：`scripts/release-trust-set.json` 列出受信任公钥（带标签）；验签接受任一受信任
  公钥，因此支持多维护者与密钥轮换——先加新钥再撤旧钥。私钥带外持有（维护者；CI 用
  `RELEASE_SIGNING_KEY` secret），不入库（`release-signing*.key` 已 gitignore）。
- `verify` 为 fail-secure：配置了信任集时强制校验两个签名，缺失或无效即失败；无信任集时
  告警并跳过，使无密钥的本地构建仍可运行。CI `release-assemble` 对组装结果签名并验签。
- 证据：`scripts/tests/test_release_sign.py`（round-trip、多钥信任集、未信任公钥、篡改文件、
  缺签名、信任集加载、fail-secure 强制）。
