---
title: "Python API"
lang: zh-CN
description: "pyrs_mqtt Python API 参考：Client、AsyncClient、Events、Message、SubscribeOptions、发布辅助函数与错误语义。"
tags:
  - docs
status: new
---

## Python API

下方签名在构建时读取 `crates/mqtt-py/pyrs_mqtt.pyi`，wheel 中同一类型面为
`pyrs_mqtt/__init__.pyi`。英文与中文共用限定符号清单和唯一签名来源；
本页中文说明独立于规范英文的运行时文档字符串维护。Rust 端见[架构](../explanation/architecture.md)。

### 连接与等待语义

`Client.connect()` 阻塞等待，`await AsyncClient.connect(...)` 异步等待后台运行时和引擎初始化，
返回时不保证已收到 broker 的成功 CONNACK。应用可通过 `on_connect` 回调确认连接成功。
当前 `connect_timeout` 限制的是初始化结果的等待时间，不是网络握手的总时限。

`AsyncClient` 的 I/O 方法为原生 asyncio 协程：
`await client.connect(...)`、`publish()`、`publish_properties()`、`subscribe()`、
`subscribe_many()`、`unsubscribe()` 与 `disconnect()`。配置、回调访问器、只读属性与
`events()` 保持同步。同步 `Client` 仍是带 Paho 风格循环方法的阻塞外观。

订阅与退订分别等待匹配的成功 SUBACK 和 UNSUBACK；拒绝、断连、原因条目数不符或十秒
确认等待超时均抛出异常。MQTT 5 的 No Subscription Existed 同样视为退订成功，
两种等待期间后台事件泵均继续接收消息。`await events.next()` 等待下一条消息、后台断连
产生的空 `Message` 或事件流关闭后的 `None`；`async for message in events` 逐条产出并
在通道关闭后正常结束，提前 `break` 不会关闭事件流。取消或超时等待中的 `next()` 不会
丢失已入队事件，任何 await 都不会阻塞 asyncio 事件循环。

`await AsyncClient.publish()`／`publish_properties()` 与阻塞 `Client.publish()` 返回接收状态：
在线为 0，离线入队为 1；调用不等待确认。
`on_publish(Message)` 在后台事件路径触发：QoS 0 成功写出后、QoS 1 收到成功 PUBACK 后、
QoS 2 收到成功 PUBCOMP 后。PUBREC 和拒绝确认不会触发成功回调。回调保留原主题、载荷、QoS、
retain 标志与 User Properties；重复确认不重复回调。订阅接收通过 `on_message` 或 `Events` 处理。

重连期间接收的 QoS 1／2 发布进入有界离线队列，QoS 0 不离线排队。运行中客户端在断连后
保留未完成交换和待发送消息。Session Present 为真时恢复原编号和阶段；为假时将应用消息作为
新交换发布，可能重复旧会话已投递的消息。客户端进程重启默认丢弃这些内存状态；配置
`persistence_path` 后可选存储会持久化并恢复状态，在 Session Present 为假时重新订阅已保存
订阅，通过 OS 文件锁在网络访问前拒绝损坏／其他身份／跨进程并发占用的存储，且不保存密码。
未配置本地持久化时，clean-session 重连不会自动恢复订阅。

MQTT 5 命令使用 CONNACK 声明不可用的功能时，抛出带标准原因名及客户端语言说明的
`RuntimeError`，连接继续可用。Maximum QoS 仅限制发布；保留消息、通配符／共享订阅或
订阅标识符不可用时，分别拒绝对应使用。UNSUBSCRIBE 始终可用。
后续连接与已接收的 QoS 1／2 发布不兼容时，消息保持顺序并持续占用队列预算，
等待兼容重连；等待期间不会触发成功回调。已处于最终阶段的交换仍可通过 PUBREL／PUBCOMP 完成。

订阅标识符必须为 `1..=268_435_455` 内的整数；省略字典键或指定 `None` 表示不使用标识符。
字典和选项对象均传播转换异常：类型不兼容时抛出 `TypeError`，整数超出 `u32` 时抛出
`OverflowError`；其余超出协议值域的标识符在发送 SUBSCRIBE 前抛出 `RuntimeError`。

在线 QoS 1／2 的接收上限为 10,000 条未完成发布及 64 MiB 数据，主题和动态属性均计入，
完成前持续占用预算；超限抛出异常，不返回接收成功。Python 事件队列和后台回调队列各自
限制为 256 条及 64 MiB，溢出关闭引擎。后台回调在独立原生线程串行执行，可重入客户端命令；
正在执行的一条回调不计入待执行队列预算。

`disconnect()`（及 `await AsyncClient.disconnect()`）最多等待三秒完成网络与驱动关闭，
唤醒 `loop_forever()`；事件流消费完已入队事件后关闭。同一客户端关闭后可重新连接。
待执行后台回调被丢弃，正在执行的回调不能强制取消，可能持续占用该线程直到返回。
显式关闭回调在驱动完成后执行，其耗时由应用自身控制。

取消等待中的发布／订阅／退订 await 会抛出 `asyncio.CancelledError`（或由
`asyncio.wait_for` 抛出 `asyncio.TimeoutError`），不会撤回已提交的 MQTT 报文，连接仍可继续使用。
取消 `connect()` 会停止本次尝试启动的后台驱动并允许稍后重新连接。取消 `disconnect()`
不会中止关闭流程；稍后再次 `disconnect()` 会等待其完成。

`publish.single()` 与 `publish.multiple()` 等待 QoS 0 成功写出、QoS 1 PUBACK 或
QoS 2 PUBCOMP 后才关闭；其 `connect_timeout` 参数限制整个连接与发布等待过程，默认十秒。
拒绝、断连或超时均抛出异常，不报告成功。

`Message.payload` 与 `Message.bytes()` 返回 `bytes`，Message 字段只读；
`Client` 的 `client_id`、`session_expiry_interval`、`receive_maximum`、`max_packet_size` 和 `topic_alias_max` 只读。
`Message` 的 QoS 和订阅的 Retain Handling 均只接受 0、1、2。共享订阅禁止 No Local。
`subscribe_many()` 在整批提交前检查参数转换和 QoS，引擎执行失败的项返回 `False`。
`on_subscribe` 报告请求的 QoS。`await Events.next()` 在后台断开时返回空 `Message`，通道关闭时返回 `None`；
`async for` 在通道关闭时正常结束而不报错。连接成功和发布完成通过回调通知。
`SubscribeOptions` 字典的全部键均可省略。两种客户端均支持仅指定 CA 的
`tls_set(ca_pem=...)`，`cert_pem`、`key_pem` 默认为 `None`。

### MQTT 5 增强认证

连接前，在 `Client` 或 `AsyncClient` 上同步调用
`set_enhanced_auth(method: str, factory: Callable[[], Any]) -> None`。重复调用替换配置，
工厂不可调用时抛出 `TypeError`。每次连接尝试（含重连）和每次新发起的重认证交换中，
`factory()` 都须返回一个新对象，实现以下同步方法：

- `initial_data() -> bytes`：提供 CONNECT 或 AUTH Reauthenticate 数据，允许 `b""`。
- `respond(challenge: bytes) -> bytes`：逐轮回答通过校验的挑战，允许零轮。
- `finish(data: bytes) -> None`：校验 CONNACK 或 AUTH Success 数据（缺失时为 `b""`）。
  校验失败须抛出异常，返回值会被忽略。

工厂与回调在后台引擎线程执行，须快速返回，禁止重入同一客户端。回调抛出异常、
响应类型不是 `bytes` 或数据超过 65,535 字节时，统一报告认证失败。
错误、异常原因链和日志均不包含回调异常详情、挑战、应答或最终证明。

`Client.reauthenticate()` 阻塞等待并释放 GIL；`await AsyncClient.reauthenticate()`
不阻塞事件循环。两者成功时均返回 `None`。取消协程或 `asyncio.wait_for` 超时只会取消等待，
不会撤回已发送的报文。引擎另有[整次交换的 10 秒期限](../guides/auth-tls.md)。
未连接或命令通道关闭时抛出本地化 `ConnectionError`；队列已满或引擎失败时抛出本地化
`RuntimeError`，引擎错误保留脱敏后的原因链。

### 语言与错误边界

构造器及一次性辅助函数接受仅关键字参数 `language="en"`；`"zh-CN"` 选择中文，
`"auto"` 显式采用环境／平台发现。只读 `client.language` 返回已解析且不可变的语言标签；
后台命令与回调日志沿用所属客户端的快照。编解码、会话、传输、TLS 和协议中的已知原因按 Rust
变体本地化。`RuntimeError`／`ConnectionError` 分类和生成的 `__cause__` 顺序保持不变；
动态诊断值及每一级生成的原因消息均进行凭据脱敏，系统／依赖措辞不翻译。原始 Rust 原因链保留到
异常转换时。Python／PyO3 转换错误和用户回调异常保持原有行为。客户端实际使用的主题、载荷字节、
属性和凭据不变，增强认证回调内部详情保持私密。详见[本地化](localization.md)。

### 公开符号

<!-- API:PYTHON -->
