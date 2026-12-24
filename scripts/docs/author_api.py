"""One-time reviewed inventory authoring; output is the maintained api.json."""

import json
import re
from pathlib import Path
import api_python
import api_rust

ROOT = Path(__file__).resolve().parents[2]
PYTHON = """
Message|An MQTT message value carrying topic, bytes, QoS, retained flag, and user properties.|MQTT 消息值，包含主题、载荷字节、QoS、保留标记和用户属性。
SubscribeOptions|Typed dictionary for subscription QoS and MQTT 5 delivery options.|订阅 QoS 与 MQTT 5 投递选项的类型字典。
Client|Synchronous client backed by a dedicated background Rust/Tokio engine.|由独立后台 Rust／Tokio 引擎驱动的同步客户端。
AsyncClient|Background client with a blocking Events stream for asyncio integration; methods are synchronous.|提供阻塞 Events 流以接入 asyncio 的后台客户端；方法本身仍为同步调用。
Events|Receiver for delivered messages; consume blocking reads outside the asyncio event-loop thread.|投递消息接收器；阻塞读取应放到 asyncio 事件循环线程之外。
publish|Namespace exposing one-shot publication helpers; no persistent client is required.|一次性发布辅助函数命名空间，无需维护持久客户端。
topic|Validated MQTT topic name; application data is never translated.|经过校验的 MQTT 主题名，应用数据不翻译。
payload|Original message payload bytes, preserved without localization.|原始消息载荷字节，不受本地化影响。
qos|Quality of service: 0 at most once, 1 at least once, 2 exactly once at the protocol level.|服务质量：0 至多一次、1 至少一次、2 协议层恰好一次。
retain|Whether this message is retained; empty retained payload deletes the stored value.|消息保留标记；空保留载荷用于删除已存的保留值。
properties|MQTT 5 User Property key/value pairs, preserved as application values.|MQTT 5 User Property 键值对，按应用原值保留。
__repr__|Return the diagnostic representation; message values are not localized.|返回诊断表示，消息值本身不本地化。
bytes|Return the payload bytes without text decoding.|返回载荷字节，不进行文本解码。
__bytes__|Return payload bytes using the Python bytes protocol.|通过 Python bytes 协议返回载荷字节。
no_local|MQTT 5: suppress delivery back to the publishing client when true.|MQTT 5：为真时不向发布消息的同一客户端回送。
retain_as_published|MQTT 5: preserve the publisher's retain bit on live delivery.|MQTT 5：活跃投递时保留发布者的 retain 位。
retain_handling|MQTT 5 retained delivery: 0 always, 1 only a new subscription, 2 never.|MQTT 5 保留投递：0 总是、1 仅新订阅、2 从不。
subscription_id|Optional MQTT 5 subscription identifier; None omits it.|可选 MQTT 5 订阅标识符；None 表示不发送。
client_id|Client identifier selected at construction; not translated.|构造时指定的客户端标识符，不翻译。
session_expiry_interval|Optional MQTT 5 session lifetime in seconds; configure before connecting.|可选 MQTT 5 会话过期间隔，单位秒；连接前配置。
receive_maximum|Local MQTT 5 inbound inflight quota; configure before connecting.|本端 MQTT 5 入站未确认消息配额；连接前配置。
max_packet_size|Local MQTT 5 maximum accepted packet size in bytes; configure before connecting.|本端 MQTT 5 可接收的最大报文字节数；连接前配置。
topic_alias_max|Optional local MQTT 5 Topic Alias Maximum; configure before connecting.|可选本端 MQTT 5 Topic Alias Maximum；连接前配置。
language|Read-only resolved language, en or zh-CN, snapshotted at construction for all background diagnostics.|只读的已解析语言 en 或 zh-CN，构造时保存快照并用于全部后台诊断。
connect|Initialize the background engine. This does not guarantee CONNACK; on_connect confirms handshake success.|初始化后台引擎；返回不代表已收到 CONNACK，通过 on_connect 确认握手成功。
username_pw_set|Set authentication credentials before connecting. None omits the password.|连接前设置认证凭据；None 表示无密码。
set_will|Set the Last Will topic, payload, QoS, and retained flag before connecting.|连接前设置遗嘱的主题、载荷、QoS 和保留标记。
set_protocol_version|Before connecting select 3/3.1, 4/3.1.1 (default), or 5/5.0. Invalid values raise ValueError.|连接前选择 3／3.1、4／3.1.1（默认）或 5／5.0；非法值抛出 ValueError。
on_message|Read the current message callback; register or clear it using set_on_message.|读取当前消息回调；通过 set_on_message 注册或清除。
on_connect|Read the current successful-connection callback; use set_on_connect to change it.|读取连接成功回调；通过 set_on_connect 修改。
on_publish|Read the publish-status callback. It does not prove PUBACK/PUBCOMP receipt.|读取发布状态回调；它不能证明收到 PUBACK／PUBCOMP。
on_subscribe|Read the successful-subscription callback (filter and granted QoS).|读取订阅成功回调，参数为过滤器和授予的 QoS。
on_disconnect|Read the disconnection callback; use set_on_disconnect to change it.|读取断连回调；通过 set_on_disconnect 修改。
on_log|Read the log callback; text follows this client's language while level tokens stay stable.|读取日志回调；文本采用所属客户端语言，级别标识保持稳定。
set_on_message|Register a Message callback, or None to clear it. Synchronize shared state accessed by background callbacks.|注册接收 Message 的回调，None 清除；后台回调访问共享状态时须同步。
set_on_connect|Register a no-argument callback for successful connection, or None to clear it.|注册无参数的连接成功回调，None 清除。
set_on_publish|Register a Message callback for send/queue completion, not broker QoS acknowledgment, or None to clear it.|注册发送／入队完成的 Message 回调，不能视为 broker QoS 确认；None 清除。
set_on_subscribe|Register a callback receiving filter and granted QoS after a successful SUBACK; None clears it.|注册成功 SUBACK 后接收过滤器与授予 QoS 的回调；None 清除。
set_on_disconnect|Register a no-argument disconnection callback, or None to clear it.|注册无参数断连回调，None 清除。
set_on_log|Register a callback receiving level and localized text; None clears it. User callback exceptions stay unchanged.|注册接收级别与本地化文本的回调；None 清除。用户回调异常保持原样。
set_connect_timeout|Set the engine-initialization wait timeout in seconds; None waits indefinitely, not an overall handshake deadline.|设置引擎初始化等待超时，单位秒；None 为无限等待，不是整个网络握手时限。
reconnect_delay_set|Set minimum and maximum reconnect backoff in milliseconds before connecting.|连接前设置重连退避的最小／最大毫秒数。
tls_set|Configure CA, client certificate, and key as PEM bytes. None omits material; trust is not implicitly disabled.|以 PEM 字节配置 CA、客户端证书与私钥；None 表示不加载，不会隐式关闭信任校验。
publish|Publish bytes with QoS/retain. Return 0 sent or 1 queued offline; an offline-window call may wait for reconnect.|按 QoS／retain 发布字节；返回 0 已发送、1 离线入队，完全离线窗口中的调用可能等待重连。
publish_properties|Publish with MQTT 5 User Property pairs; returns the same send/queue status as publish.|携带 MQTT 5 User Property 键值对发布，返回语义同 publish。
subscribe|Wait for matching successful SUBACK. Rejection, disconnect, or the 10-second SUBACK timeout raises.|等待匹配的成功 SUBACK；拒绝、断连或 10 秒 SUBACK 超时均抛出异常。
subscribe_many|Subscribe to several filter/options pairs and return per-filter outcomes; successful completion uses SUBACK semantics.|订阅多组过滤器／选项并返回各过滤器结果；成功完成遵循 SUBACK 等待语义。
unsubscribe|Remove a topic-filter subscription; the filter string remains application data.|移除主题过滤器订阅，过滤器字符串始终作为应用数据处理。
disconnect|Request a normal disconnect and stop the background client; normal disconnect suppresses the Will.|请求正常断连并停止后台客户端；正常断连抑制遗嘱。
loop_start|Paho-style compatibility no-op: connect already starts the background pump.|Paho 风格兼容空操作；connect 已启动后台事件泵。
loop_forever|Release the GIL and block until disconnect signals shutdown.|释放 GIL 并阻塞，直到 disconnect 发出关闭信号。
__enter__|Enter the client context manager and return the client.|进入客户端上下文管理器并返回客户端。
__exit__|Disconnect while leaving the context manager.|退出上下文管理器时断开连接。
next|Block for the next Message; return None when the stream closes. Use asyncio.to_thread in asyncio hosts.|阻塞等待下一条 Message，流关闭时返回 None；asyncio 宿主使用 asyncio.to_thread。
events|Return the blocking delivered-message receiver used by asyncio integration.|返回用于 asyncio 集成的阻塞投递消息接收器。
single|Create a temporary client, publish one message, then disconnect; language is keyword-only and defaults to en.|创建临时客户端、发布一条消息后断连；language 为仅关键字参数，默认 en。
multiple|Create a temporary client, publish topic/payload/QoS/retain tuples, then disconnect; language defaults to en.|创建临时客户端，发布主题／载荷／QoS／retain 元组列表后断连；language 默认 en。
"""

RUST = """
mqtt-proto|Packet Connect Connack Publish Subscribe Unsubscribe Message Properties Property QoS ReasonCode LastWill ProtocolVersion TopicFilter TopicName ProtoError|Protocol packet/value definitions and validation shared by all engines.|各引擎共用的协议报文／值定义与校验。
mqtt-codec|MqttCodec CodecError probe_connect_version decode_frame encode_packet|Version-aware MQTT framing, incremental decoding, and encoding with packet-size enforcement.|按协议版本进行 MQTT 分帧、增量解码与编码，强制报文大小限制。
mqtt-proto|DEFAULT_MAX_PACKET_SIZE|Default 1 MiB packet-size limit used by the broker codec.|broker 编解码器使用的默认 1 MiB 报文大小限制。
mqtt-proto|DEFAULT_RETAINED_MAX_ENTRIES|Default retained-message entry limit: 10,000.|保留消息默认条目上限：10,000。
mqtt-proto|DEFAULT_RETAINED_MAX_BYTES|Default retained-message byte limit: 64 MiB.|保留消息默认字节上限：64 MiB。
mqtt-session|Session SessionConfig SessionRole Event Action CloseReason SessionError|Pure connection state-machine contract: inject time/events and execute the resulting actions externally.|纯连接状态机契约：注入时间／事件，在外部执行返回的动作。
mqtt-router|Router SharedStrategy SubscribeEntry RecipientBuffers|Subscription/retained routing, shared-member strategy, and reusable recipient buffers without network I/O.|无网络 I/O 的订阅／保留路由、共享成员策略及可复用接收者缓冲。
mqtt-router|Recipient Match|Recipient metadata and normal/shared match candidates; Match is re-exported as RouteMatch.|接收者元信息与普通／共享候选匹配；Match 以 RouteMatch 重新导出。
mqtt-transport|Stream connect listen Listener TransportConfig ListenerConfig WsByteStream MqttUri Scheme TransportError|TCP/TLS/WebSocket transport contract; configure trust explicitly and keep connection failures separate from listener failures.|TCP／TLS／WebSocket 传输契约；显式配置信任，区分连接级与监听级失败。
mqtt-broker|BrokerShared BrokerSharedBuilder|Shared broker services and builder; production must supply authentication and authorization policy.|broker 共享服务与构建器；生产环境必须提供认证与授权策略。
mqtt-broker|BrokerConfig OverflowPolicy StoreBackend|Broker limits, bounded-queue overflow behavior, and optional persistent storage selection.|broker 资源限制、有界队列溢出行为及可选持久化后端选择。
mqtt-broker|accept_loop accept_loop_tls run_connection sweep_once|Accept/drive connections or sweep expired sessions/messages; caller owns runtime scheduling and injected time.|接受／驱动连接或清理过期会话／消息，由调用方负责运行时调度和时间注入。
mqtt-broker|Authenticator Acl AllowAllAuth DenyAllAcl UserListAuth|Authentication/authorization extension points and built-in policies; AllowAllAuth is development-only, DenyAllAcl denies by default.|认证／授权扩展点与内置策略；AllowAllAuth 仅开发用，DenyAllAcl 默认拒绝。
mqtt-broker|SessionStore MessageStore RetainedStore Registry|Session registration and pluggable committed session/inflight/retained storage contracts.|会话注册与可插拔的已提交会话／未确认消息／保留消息存储契约。
mqtt-client|Client ClientConfig ClientEvent PublishResult ClientError|Background MQTT client contract: initialization, bounded offline state, reconnect backoff, and event/result reporting.|后台 MQTT 客户端契约：初始化、有界离线状态、重连退避及事件／结果报告。
mqtt-cli|PubArgs BrokerArgs|CLI argument model in the mqtt binary, not a reusable library target; see the CLI reference for flag semantics.|mqtt 二进制中的 CLI 参数模型，并非可复用库 target；选项语义见 CLI 参考。
"""

VARIANTS = """
WildcardInTopicName|Publish topic contains wildcards.|发布主题包含通配符。
InvalidTopicLayer|Invalid topic layer or trailing plus wildcard.|主题层级或末尾加号通配符非法。
InvalidHashPosition|Multi-level wildcard is not the final/sole layer.|多层通配符不在末层或非独占层。
InvalidUtf8|Invalid MQTT UTF-8 or forbidden null code point.|MQTT UTF-8 非法或含被禁止的空码点。
StringTooLong|String exceeds the two-byte length field.|字符串超出双字节长度字段范围。
MalformedVarint|Invalid variable integer or Remaining Length overflow.|变长整数非法或 Remaining Length 溢出。
ZeroPacketId|Packet identifier must be nonzero.|报文标识符必须非零。
UnsupportedProtocol|Protocol name and level combination is unsupported.|协议名与级别组合不受支持。
LegacyMqtt31Rejected|Legacy MQTT 3.1 rejected by the selected validation policy.|所选校验策略拒绝旧版 MQTT 3.1。
ReasonNotAllowed|Reason code is not allowed for this packet kind.|此报文类型不允许该原因码。
PropertyNotAllowed|Property is not allowed for this packet kind.|此报文类型不允许该属性。
DuplicateProperty|A non-repeatable property occurs more than once.|不可重复属性出现多次。
MalformedProperty|A property's encoded value is invalid.|属性编码值非法。
ProtocolError|Protocol semantics were violated; retain the supplied detail.|违反协议语义，保留所附详情。
Malformed|Packet structure is malformed.|报文结构畸形。
ClientIdNotValid|Client identifier does not meet protocol constraints.|客户端标识符不符合协议约束。
MalformedRemainingLength|Remaining Length encoding is malformed.|Remaining Length 编码畸形。
PacketTooLarge|Packet exceeds the configured maximum byte size.|报文超出配置的最大字节数。
InvalidFlags|Fixed-header flags disagree with the packet kind.|固定头标志与报文类型不符。
Truncated|Insufficient bytes for a complete field or body.|字节不足以组成完整字段或报文体。
Proto|Typed underlying protocol error, preserving its source.|类型化的底层协议错误，保留来源。
Io|Underlying I/O error, preserving its source.|底层 I/O 错误，保留来源。
PacketIdNotInFlight|Acknowledgment references an identifier not inflight.|确认引用了未处于未确认状态的报文标识符。
ReceiveMaximumExceeded|Inbound inflight count exceeds the negotiated quota.|入站未确认消息数超出协商配额。
PacketIdInUse|Packet identifier is already assigned to an active exchange.|报文标识符已被进行中的交换占用。
QosEscalation|Delivery QoS exceeds subscription QoS.|投递 QoS 超出订阅 QoS。
MissingHost|URI does not contain a host.|URI 缺少主机。
MissingPort|URI does not provide a required port.|URI 缺少所需端口。
UnsupportedScheme|URI transport scheme is unsupported.|URI 传输方案不受支持。
InvalidUri|URI syntax could not be parsed.|URI 语法无法解析。
TlsConfig|TLS trust/certificate/key configuration is missing or invalid.|TLS 信任／证书／密钥配置缺失或非法。
TlsMaterial|TLS certificate/key material could not be loaded.|无法加载 TLS 证书／密钥材料。
WsSubprotocol|WebSocket subprotocol is not the required mqtt value.|WebSocket 子协议不是所需的 mqtt 值。
Connect|Transport connection failed; preserve the underlying detail.|传输连接失败，保留底层详情。
Listen|Listener creation or operation failed.|监听器创建或运行失败。
Rejected|Broker rejected the connection with a reason code.|broker 以原因码拒绝连接。
SubscriptionRejected|Broker rejected the subscription with a reason code.|broker 以原因码拒绝订阅。
SubscriptionTimeout|Successful matching SUBACK did not arrive within the wait limit.|等待时限内未收到匹配的成功 SUBACK。
NotConnected|Operation requires a connected client.|操作要求客户端已连接。
OfflineQueueFull|Bounded offline queue reached its configured capacity.|有界离线队列已达到配置容量。
Codec|Framing or codec operation failed.|分帧或编解码操作失败。
ShuttingDown|Client is shutting down and cannot accept the operation.|客户端正在关闭，无法接受该操作。
"""


def pairs(text):
    return {
        parts[0]: {'en': parts[-2], 'zh-CN': parts[-1]}
        for line in text.strip().splitlines()
        if (parts := line.split('|'))
    }


def main():
    descriptions, variant_descriptions = pairs(PYTHON), pairs(VARIANTS)
    py = api_python.inventory((ROOT / 'crates/mqtt-py/pyrs_mqtt.pyi').read_text(encoding='utf-8'))
    output = {'python': {}, 'rust': []}
    for name, signature in py.items():
        key = name.rsplit('.', 1)[-1]
        if key == '__init__':
            parent = name.split('.')[-2]
            pair = (
                {
                    'en': f'Construct {parent} with the signature below; client/helper language is keyword-only and defaults to en.',
                    'zh-CN': f'按下方签名构造 {parent}；客户端／辅助函数的 language 为仅关键字参数，默认 en。',
                }
                if parent != 'Message'
                else {
                    'en': 'Construct a message with validated topic/QoS and optional retained flag/user properties.',
                    'zh-CN': '构造消息，校验主题／QoS，可指定保留标记和用户属性。',
                }
            )
        else:
            pair = descriptions[key].copy()
        output['python'][name] = dict(pair, signature_sha256=api_python.signature_hash(signature))
    for line in RUST.strip().splitlines():
        crate, names, en, zh = line.split('|')
        for name in names.split():
            candidates = [
                p
                for p in (ROOT / 'crates' / crate / 'src').rglob('*.rs')
                if re.search(
                    rf'(?m)^pub (?:async )?(?:struct|enum|trait|const|fn) {name}\b', p.read_text(encoding='utf-8')
                )
            ]
            if len(candidates) != 1:
                raise ValueError((name, candidates))
            path = candidates[0]
            signature = api_rust.declaration(path.read_text(encoding='utf-8'), name)
            symbol = (
                ('mqtt' if crate == 'mqtt-cli' else crate.replace('-', '_'))
                + '::'
                + ('RouteMatch' if name == 'Match' else name)
            )
            record = {
                'id': symbol,
                'name': name,
                'source': path.relative_to(ROOT).as_posix(),
                'en': en,
                'zh-CN': zh,
                'signature_sha256': api_python.signature_hash(signature),
            }
            if name.endswith('Error'):
                record.update(error=True, variants={v: variant_descriptions[v] for v in api_rust.variants(signature)})
            output['rust'].append(record)
    (ROOT / 'docs/i18n/api.json').write_text(json.dumps(output, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(len(output['python']), 'Python symbols;', len(output['rust']), 'Rust declarations')


if __name__ == '__main__':
    main()
