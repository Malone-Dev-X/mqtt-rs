---
title: "认证与 TLS"
lang: zh-CN
description: "为 mqtt-rs broker 与客户端配置用户名密码认证、TLS 与双向 TLS（mTLS）。"
tags:
  - docs
status: new
---

## 认证与 TLS

目标：让 broker 拒绝匿名客户端，并在生产用 TLS（含 mTLS）加密与验证对端。
前置：本仓已构建 `mqtt`，证书夹具见 `crates/mqtt-py/tests/certs/`（CA + server + client，测试专用）。

### 1. 用户名/密码认证档案（`--auth-file`）

认证档案按用户匹配**加盐迭代 SHA-256 哈希**（不落明文口令）。每个条目含
十六进制 `salt`、正整数 `iterations` 与 `hash`，并可带可选 `"groups": ["ops", ...]` 参与
用户组 ACL。用 `mqtt auth-hash` 生成条目：

```bash
# 生成一个哈希条目并包入认证档案的 "users" 数组：
entry="$(./target/debug/mqtt auth-hash alice 'secret1')"
printf '{"users": [%s]}\n' "$entry" > users.json
# users.json 不含明文口令 → chmod 600，勿入仓库/日志
chmod 600 users.json

./target/debug/mqtt broker --listen mqtt://127.0.0.1:1883 --auth-file ./users.json
```

加载时含明文 `password` 字段的旧条目会被拒绝（`AuthFileLegacyPlaintext`），
需改用 `auth-hash` 重新生成。未知的顶层或用户条目 JSON 字段同样会被拒绝，不会被静默忽略。
用户名须非空、无首尾空白且不重复（`AuthFileInvalidUser`、`AuthFileDuplicateUser`）；
重复条目不会静默遮蔽先前的凭据。

**拒绝行为**（fail-secure）：

- 无凭据 / 错凭据 → v5 CONNACK `NotAuthorized`(0x87)、v3 `BadUserNamePassword`(0x04)。
- 客户端侧：`mqtt pub -u mqtt://user:pass@127.0.0.1:1883 ...`（URI 内嵌凭据），
  或 Python `pyrs_mqtt.Client(uri, username="alice", password="secret1")`。

!!! note "认证与授权边界"
    认证器为可插拔 `Authenticator` trait（默认 `AllowAllAuth` 仅 dev）。v5 增强认证
    （AUTH 挑战／应答）的 `auth_challenge` 未实现 → 默认 `Reject`（fail-secure）。
    认证只验证凭据，不授予主题访问权限。CLI 使用 `--acl-file` 加载主题授权；自定义
    Rust broker 可使用 `DenyAllAcl` 或实现自己的 ACL。

#### MQTT 5 首次增强认证（Rust）

实现 `Authenticator::begin_enhanced_auth(&Connect)`，为支持的 Authentication Method
返回新的 `Box<dyn EnhancedAuthSession>`。其 `step(&[u8]) -> AuthReply` 首先接收 CONNECT
的 Authentication Data，随后接收每轮已通过协议校验的客户端回复。
`AuthReply` 复用原有 `AuthResult` 并附带 `Bytes`：

- `Continue` 发送 AUTH `ContinueAuthentication`（0x18）、原认证方法和挑战数据。
- `Allow` 以 CONNACK `Success`、原认证方法及可选最终服务端数据完成认证；允许零轮 AUTH。
- `Reject` 发送 CONNACK `NotAuthorized`（0x87），丢弃其附带数据。

仅 MQTT 5 CONNECT 携带认证方法时才调用工厂。返回 `None` 则使用旧 `authenticate` 回调，
其中只有 `Allow` 成功；已有实现无需添加新方法。工厂和 `step` 不负责网络 I/O 或可靠投递
Session 的恢复。

Rust 客户端以 `ProtocolVersion::V5` 配置
`ClientConfig::enhanced_auth(EnhancedAuth::new(method, factory))`。每次连接尝试创建新的
`AuthSession`，三个回调均须实现：`initial_data` 生成 CONNECT 数据，`respond` 回答每轮
合法挑战，`finish` 校验最终 CONNACK 数据；缺失数据作为空切片传入。应用必须显式实现
最终校验，只有成功后才发出 `Connected`、恢复 Session 和重放排队发布。
`Client::connect` 在握手完成前返回句柄，网络／认证失败由后台驱动按配置退避重试。

初始交换每轮 AUTH 必须使用原方法和 `ContinueAuthentication`，双方均在算法回调前校验。
方法、原因码或业务报文非法即终止交换；broker 的协议拒绝使用 CONNACK
`ProtocolError`（0x82）。客户端保留失败 CONNACK 的原始原因码，不要求其回显方法。
broker 的认证／admission 共用一次 `connect_timeout`；客户端在传输建立后，为 CONNECT
及全部 AUTH／CONNACK 工作共用一次 10 秒期限。挑战不会刷新期限。回调为同步调用，
必须快速返回且不能阻塞 I/O；超时无法抢占阻塞中的回调。

每个认证数据值最多 65535 字节。broker 算法回复超限时以 CONNACK
`ImplementationSpecificError` 拒绝；客户端回调错误和数据超限均返回通用认证失败。
broker 还按 CONNECT Maximum Packet Size 检查完整编码后的 AUTH 和成功 CONNACK，
包括认证方法、最终数据及分配的 client ID；最终报文在接管或恢复 Session 前检查。
报文超限时，仅在最小拒绝响应可容纳的情况下发送 CONNACK `PacketTooLarge`（0x95），
否则直接关闭连接，不发送报文。
新增认证包装类型的 Debug 隐去数据，握手错误、日志和客户端事件不包含认证字节。

CONNACK 前尚未知服务端接收上限，客户端 CONNECT 和 AUTH 使用协议发送上限。
CONNACK 后独立协商的对端上限约束全部发送，包含重认证。可选诊断属性可按需删除，
认证方法与数据保持完整；详见[报文长度上限](../explanation/architecture.md#_5)。

EOF、DISCONNECT、超时或停机均释放交换状态。broker 认证失败不会接管旧连接、恢复／删除
其 Session 或激活新 CONNECT 的 Will；客户端失败保留原有投递 Session，下次尝试重新创建
算法状态。ACL 身份仍使用 CONNECT 用户名（或 `anonymous`）与最终 client ID，算法不提供
独立主体映射。

运行自包含的 broker／client 示例：

```bash
cargo run -p rs-mqtt-broker --example enhanced_auth --locked
```

`crates/mqtt-broker/examples/enhanced_auth.rs` 演示两轮挑战、最终证明校验、重认证和 QoS 1 消息投递。
固定字节仅用于演示。增强认证算法由应用提供，CLI 不提供增强认证回调或重认证命令。
[Mosquitto 互操作检查](../explanation/interop.md)用 `interop_auth` 验证外部 broker 的首次增强认证。

#### 已建立连接上的重认证

接受携带认证方法的 MQTT 5 CONNECT 后，成功 CONNACK 回显原认证方法，对端可用 AUTH
`Reauthenticate`（0x19）发起重认证，再用 `ContinueAuthentication`（0x18）继续，
每轮均携带原认证方法。broker 先校验方法和顺序，再调用 `auth_challenge`。
该钩子改为返回 `AuthReply`（见 [Rust 迁移说明](../api/rust.md)），不复用首次认证会话。

- `Continue` 发送 AUTH `ContinueAuthentication`，携带原认证方法和 `data` 中的挑战。
- `Allow` 发送 AUTH `Success`（0x00），携带原认证方法和 `data` 中的最终数据。
- `Reject` 丢弃 `data`，发送 DISCONNECT `NotAuthorized`（0x87）并关闭连接。

方法、方向或顺序错误时发送 `ProtocolError`（0x82）并关闭连接。响应数据超过 65,535 字节时，
broker 关闭连接，若包大小允许则先发送 DISCONNECT `ImplementationSpecificError`（0x83）。
broker 不会截断认证数据或发送超过协商上限的报文。

Rust 端调用 `client.reauthenticate().await?`。Python 的两种客户端均在连接前调用
`set_enhanced_auth(method, factory)`，连接后调用 `client.reauthenticate()` 或
`await async_client.reauthenticate()`。每次交换使用新的[认证会话](../api/python.md)：
`initial_data` 提供初始数据，`respond` 回答零轮或多轮挑战，`finish` 校验最终证明。
交换期间发布、订阅与保活继续工作。

从首次发送 AUTH Reauthenticate 起，客户端所有轮次共用 10 秒期限。同步回调无法被抢占。
取消等待不会撤回已提交的报文。超时、拒绝、协议错误或证明校验失败会结束连接；
重连时使用新会话重新执行首次认证。

#### 对外生产监听：认证 + ACL + TLS

对外监听时应同时启用这三层保护。ACL principal 与认证用户名精确匹配；发布规则使用
MQTT 主题过滤器，订阅规则也是 MQTT 主题过滤器，并按覆盖关系授权：请求过滤器匹配的主题
必须全部被授权过滤器匹配，字符串完全相等也包含在内。例如授权 `sensors/#` 允许订阅
`sensors/+` 或 `sensors/room1/#`，但不允许订阅 `#`；首层通配符不覆盖 `$` 主题；有效的
`$share/<group>/<filter>` 请求按 `<filter>` 检查，原始字符串精确相等的授权仍保留。

遗嘱主题在 CONNECT 时检查发布权限，实际发布前再次检查，retained 写入也受同一授权约束。
ACL 身份使用最终的 client ID，包括服务器分配的 ID。活跃会话和持久会话均绑定认证主体；
其他主体不能接管、恢复，也不能通过 Clean Start 删除它。重连会按当前 ACL 重新检查已有
订阅，并等待旧连接结束后再恢复状态。旧版本中未保存主体的记录会被拒绝；应改用新的
client ID，或停机后显式清理旧会话。开发模式下未提供用户名的连接共用 `anonymous` 主体。

```bash
# 两个文件包含安全配置；限制读写权限并勿提交到 Git。
entry="$(./target/debug/mqtt auth-hash alice 'replace-with-a-secret')"
printf '{"users": [%s]}\n' "$entry" > users.json
cat > acl.json << 'EOF'
{"principals": [{"principal": "alice", "publish": ["sensors/alice/#"], "subscribe": ["sensors/alice/+"]}]}
EOF
chmod 600 users.json acl.json

./target/debug/mqtt broker --listen mqtts://0.0.0.0:8883 \
  --tls-cert ./certs/server.crt --tls-key ./certs/server.key \
  --auth-file ./users.json --acl-file ./acl.json --production
```

客户端应使用与服务端证书匹配的主机名、`alice` 凭据，以及上面 ACL 授予的主题操作。
`--production` 会拒绝缺少认证/ACL 来源、监听器为空、存在外网明文监听，或 TLS 监听器
未配置证书/私钥路径的配置。

#### 用户组、角色与注入式外部认证器

`Identity` 包含 `principal`、`client_id` 与 `groups`。`UserListAuth` 在认证成功后从
认证档案条目填充 `groups`；自定义 `Authenticator` 可实现
`identity_groups(&Connect, &str) -> Vec<String>`（默认空）从外部目录/令牌来源返回组。
空名称被忽略，组在 Will、Session 与 ACL 判定前排序去重。重认证校验身份但不改变已捕获组。

ACL JSON 在 `principals` 外新增 `groups` 数组；两者使用相同的
`publish`/`subscribe`/`deny_publish`/`deny_subscribe` 字段与模式：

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

主体与所有匹配组的规则合并，任意匹配的拒绝规则优先；既无主体条目也无匹配组的身份即使
在 `denylist` 模式也拒绝。allowlist 需要显式匹配的允许规则；denylist 对已知主体/组
允许未命中操作，除非被拒绝规则命中。订阅过滤器覆盖、共享订阅前缀与 `$` 隔离跨全部匹配
规则判定。无效、重复或带首尾空白的主体与组名及未知字段会导致加载失败。

Rust 自定义认证可通过 `BrokerSharedBuilder::auth` 与 `.acl` 注入全局策略，通过
`.listener_auth(listener_uri, Arc<dyn Authenticator>)` 覆盖该监听器的配置/全局认证器；
未知监听器键使 `build()` 失败。注入的认证/ACL 来源在 `apply_reload` 后保留，优先于配置
文件，并计入库级生产安全守卫；监听器集合变化仍会使重载失败。可运行示例演示外部凭据校验、
返回用户组与纯组 ACL 授权：

```bash
cargo run -p rs-mqtt-broker --example external_auth --all-features
```

CLI/TOML 文件适配层加载 `auth_file`、`acl_file` 与 TLS 证书/私钥/CA 依赖。配置
`--config`（以及仅用 CLI 文件参数）时，broker 除 TOML 外每秒轮询这些文件内容。有效变更
经完整校验后原子应用到新连接；无效/缺失内容会完整保留上一份认证/ACL/TLS 策略与 TLS
acceptor；修复内容后自动重试。已有连接保留连接建立时捕获的策略。修改监听绑定或其他
启动期配置（上限、存储、工作线程、限速、`ops_*`、`[otlp]`）会拒绝重载并保留上一份
策略；这些字段需要重启。

### 2. TLS 单向（`mqtts://`）

服务端配置证书/私钥（rustls）；客户端按方案校验：

```bash
# 服务端
./target/debug/mqtt broker --listen mqtts://127.0.0.1:8883 \
  --tls-cert ./certs/server.crt --tls-key ./certs/server.key

# 客户端（CLI）：mqtts:// 启用证书验证；私有/自签 CA 需显式提供
./target/debug/mqtt sub -u mqtts://127.0.0.1:8883 --ca ./certs/ca.crt 'sensors/#' --count 1
```

`pub`、`sub`、`bench` 支持 `--ca <FILE>`、`--cert <FILE>`、`--key <FILE>` 与
`--username <NAME>`，选择档案时也会应用档案中对应的 TLS 与用户名字段。显式 `--ca` 会整体
替换内置 Mozilla 公共根证书；服务端使用私有或自签 CA 时必须显式提供 CA。`--cert` 与
`--key` 必须同时提供。未提供显式 CA 时，客户端仍使用内置 Mozilla 公共根证书校验证书，
公共 broker 无需额外参数即可连接。`--tls-cert/--tls-key/--tls-client-ca` 仍是服务端监听
选项；Python／Rust API 也可通过程序方式提供相同的客户端 TLS 材料。

Python 客户端显式 CA（防中间人；自签/私有 CA 必须）：

```python
c = pyrs_mqtt.Client("mqtts://127.0.0.1:8883", client_id="tls-1")
c.tls_set(ca_pem=open("certs/ca.crt", "rb").read())
c.connect()
```

!!! note "信任策略须显式配置（生产安全）"

    未配置 CA 时客户端信任随二进制内置的 Mozilla 公共根证书；显式配置的 CA 会整体替换该信任库。
    任何情况下 TLS 握手都会校验证书。`ca_pem` 非空但 0 张可解析证书 → fail-secure 报错（不静默降级）。

### 3. mTLS（双向认证）

服务端**要求**客户端出示由该 CA 签发且校验通过的证书（`WebPkiClientVerifier`，默认拒绝匿名）：

```bash
# 服务端：追加 --tls-client-ca（CA 文件）
./target/debug/mqtt broker --listen mqtts://127.0.0.1:8883 \
  --tls-cert ./certs/server.crt --tls-key ./certs/server.key \
  --tls-client-ca ./certs/ca.crt
```

=== "CLI"

    ```bash
    ./target/debug/mqtt pub -u mqtts://127.0.0.1:8883 \
      --ca ./certs/ca.crt --cert ./certs/client.crt --key ./certs/client.key \
      sensors/alice/temp 22.5 --qos 1 --wait
    ```

=== "Python"

    ```python
    c = pyrs_mqtt.Client("mqtts://127.0.0.1:8883", client_id="mtls-1")
    c.tls_set(
        ca_pem=open("certs/ca.crt", "rb").read(),
        cert_pem=open("certs/client.crt", "rb").read(),
        key_pem=open("certs/client.key", "rb").read(),
    )
    c.connect()
    ```

=== "Rust"

    ```rust
    use mqtt_client::ClientConfig;
    use mqtt_transport::TransportConfig;

    let config = ClientConfig {
        uri: "mqtts://127.0.0.1:8883".into(),
        client_id: "mtls-1".into(),
        transport_config: TransportConfig {
            ca_pem: Some(std::fs::read("certs/ca.crt")?),
            client_cert_pem: Some(std::fs::read("certs/client.crt")?),
            client_key_pem: Some(std::fs::read("certs/client.key")?),
            ..Default::default()
        },
        ..Default::default()
    };
    ```

**行为**：无/错 client 证书在 TLS 握手阶段被拒（零投递）；有证书往返投递正常。
证据：`crates/mqtt-py/tests/test_tls.py`（4 用例：单向往返 + 无 CA 零投递 + mTLS 往返 + 无证书零投递）。

### 4. 生产收紧清单

`--production` 会要求 `require_auth`、认证与 ACL 文件路径、至少一个监听器，并且每个监听器
必须为回环明文或已配置证书/私钥路径的 TLS。即使另有 TLS 监听器，外网明文监听也会被拒绝。
未启用 `--production` 时，开发启动仍可使用，并保留安全提示。此配置检查不会验证自定义
Rust `Authenticator`/`Acl` 实现；文件权限和自定义策略仍须单独审查。

### 相关

- [安全态势](../explanation/security-posture.md)：同类产品已知 issue 对照与「已核验免疫」证据。
- [协议合规](../explanation/conformance.md)：TLS／mTLS 握手、CA 材料校验与连接参数测试。
