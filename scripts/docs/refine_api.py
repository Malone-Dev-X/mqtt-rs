"""One-time reviewed descriptions; api.json is the maintained output."""

import json
from pathlib import Path
import api_python

DESCRIPTIONS = """
Packet|Tagged MQTT control-packet enum; select the negotiated protocol version when encoding or decoding.|MQTT 控制报文枚举；编解码时须选择已协商的协议版本。
Connect|CONNECT packet fields: protocol, client identity, keepalive, credentials, Will, and MQTT 5 properties.|CONNECT 报文字段：协议、客户端标识、心跳、凭据、遗嘱及 MQTT 5 属性。
Connack|Connection acknowledgment with session-present state, reason code, and negotiated properties.|连接确认，包含会话存在标志、原因码和协商属性。
Publish|Wire PUBLISH with topic, payload, QoS, DUP/retain flags, optional packet identifier, and properties.|线上的 PUBLISH 报文，包含主题、载荷、QoS、DUP／retain、可选报文标识符与属性。
Subscribe|SUBSCRIBE request with nonzero packet identifier, filters/options, and properties.|SUBSCRIBE 请求，包含非零报文标识符、过滤器／选项及属性。
Unsubscribe|UNSUBSCRIBE request identifying topic filters to remove and MQTT 5 properties.|UNSUBSCRIBE 请求，指定要移除的主题过滤器及 MQTT 5 属性。
Message|Application message value independent of wire packet identifiers: topic, bytes, QoS, retain, and properties.|不依赖线上报文标识符的应用消息值：主题、字节、QoS、retain 与属性。
Properties|Validated collection of MQTT 5 properties; rejects duplicate non-repeatable identifiers.|经过校验的 MQTT 5 属性集合，拒绝不可重复标识符的重复项。
Property|Typed MQTT 5 property values; identifiers and application values are never translated.|类型化 MQTT 5 属性值；标识符及应用值不翻译。
QoS|Ordered QoS 0/1/2 enum; invalid bit pattern 3 is rejected and delivery uses the lower negotiated QoS.|有序 QoS 0／1／2 枚举，拒绝位模式 3，投递采用双方较低的 QoS。
ReasonCode|MQTT reason-code enum with packet-specific legality checks; numeric codes remain invariant.|MQTT 原因码枚举，按报文类型检查合法性，数值不变。
LastWill|Last Will topic, payload, QoS, retain, and properties carried in CONNECT for abnormal disconnection.|CONNECT 携带的遗嘱主题、载荷、QoS、retain 与属性，用于异常断连。
ProtocolVersion|Negotiated MQTT 3.1 (MQIsdp/3), 3.1.1 (MQTT/4), or 5.0 (MQTT/5).|协商后的 MQTT 3.1（MQIsdp／3）、3.1.1（MQTT／4）或 5.0（MQTT／5）。
TopicFilter|Validated subscription filter supporting + and # with MQTT system-topic isolation.|经过校验的订阅过滤器，支持 +／# 并遵循 MQTT 系统主题隔离。
TopicName|Validated publish topic: UTF-8 and depth checked, wildcards forbidden.|经过校验的发布主题，检查 UTF-8 与深度，禁止通配符。
ProtoError|Typed protocol validation failure; its standard Display is deterministic English. Variant meanings follow below.|类型化协议校验错误，标准 Display 为确定性英文；变体含义见下方。
MqttCodec|Per-connection codec storing protocol version and Maximum Packet Size; adapts to tokio-util framing.|每连接编解码器，保存协议版本和 Maximum Packet Size，适配 tokio-util 分帧。
CodecError|Typed framing/encoding failure with v5 reason mapping; preserves protocol and I/O sources.|类型化分帧／编码错误，可映射 v5 原因码并保留协议／I/O 来源。
probe_connect_version|Inspect the embedded CONNECT protocol name/level before choosing a version-specific codec.|选择版本专用编解码器前探测 CONNECT 内嵌的协议名与级别。
decode_frame|Incrementally decode one frame from BytesMut using the selected version and maximum byte size.|按所选版本和最大字节数从 BytesMut 增量解码一帧。
encode_packet|Encode a validated packet into BytesMut using the selected MQTT version.|按所选 MQTT 版本将经过校验的报文编码到 BytesMut。
Session|Pure connection state machine; handle injected events/time and execute returned actions in the I/O owner.|纯连接状态机，处理注入的事件／时间，由 I/O 所有者执行返回动作。
SessionConfig|Role, inbound Receive Maximum, outbound quota, keepalive, and topic-alias limits for a session.|会话角色、入站 Receive Maximum、出站配额、心跳及主题别名上限。
SessionRole|Select client or server behavior of the shared session state machine.|选择共用会话状态机的客户端或服务端行为。
Event|State-machine input: inbound packet, send request, subscription changes, tick, or reconnect.|状态机输入：入站报文、发送请求、订阅变化、时钟触发或重连。
Action|State-machine output requesting send, delivery, persistence, close, or timer effects.|状态机输出，请求发送、投递、持久化、关闭或定时副作用。
CloseReason|Typed reason for closing a connection, including protocol, quota, and keepalive conditions.|类型化连接关闭原因，包括协议、配额与心跳条件。
SessionError|Typed session validation/state failure; standard Display stays English and variants are explained below.|类型化会话校验／状态错误；标准 Display 保持英文，变体见下方说明。
Router|Pure subscription/retained routing with normal fanout and one selected member per shared group.|纯订阅／保留路由，普通订阅扇出，共享组每条选择一个成员。
SharedStrategy|Select fair round-robin or topic-hash sticky member selection for shared subscriptions.|选择共享订阅的公平轮询或按主题哈希固定成员策略。
SubscribeEntry|Router subscription metadata including filter, QoS/options, client identity, and shared group.|路由订阅元信息，包括过滤器、QoS／选项、客户端标识与共享组。
RecipientBuffers|Reusable matching/recipient buffers for routing without repeated hot-path allocation.|可复用匹配／接收者缓冲，避免热路径反复分配。
Recipient|Delivery-recipient metadata carried from Trie matching into broker fanout.|由 Trie 匹配传递到 broker 扇出的投递接收者元信息。
Match|Normal or shared-group candidate match; publicly re-exported by mqtt_router as RouteMatch.|普通或共享组候选匹配；由 mqtt_router 公开重导出为 RouteMatch。
Stream|AsyncRead + AsyncWrite byte-stream abstraction shared by TCP, TLS, and WebSocket transports.|TCP、TLS、WebSocket 共用的 AsyncRead + AsyncWrite 字节流抽象。
connect|Open a byte-stream connection using a parsed URI and explicit transport/TLS configuration.|按已解析 URI 与显式传输／TLS 配置建立字节流连接。
listen|Create a listener for a parsed URI using server certificate/key and optional client CA configuration.|按已解析 URI 创建监听器，使用服务端证书／密钥及可选客户端 CA 配置。
Listener|Transport listener with connection-level handshake failures distinguishable from listener failures.|传输监听器，区分连接级握手失败与监听器故障。
TransportConfig|Client transport configuration, including explicit CA and optional client certificate/private key bytes.|客户端传输配置，包括显式 CA 和可选客户端证书／私钥字节。
ListenerConfig|Server transport configuration including certificate, private key, and optional mTLS client CA.|服务端传输配置，包括证书、私钥及可选 mTLS 客户端 CA。
WsByteStream|Adapt WebSocket message frames into an asynchronous byte stream; MQTT packets may span frames.|将 WebSocket 消息帧适配为异步字节流，MQTT 报文可跨帧。
MqttUri|Parsed MQTT URI with transport scheme, host/port, and connection components.|解析后的 MQTT URI，包含传输方案、主机／端口及连接组成项。
Scheme|Supported mqtt/mqtts/ws/wss transport schemes; token spelling is stable.|支持的 mqtt／mqtts／ws／wss 传输方案，标识拼写稳定。
TransportError|Typed URI/TLS/WebSocket/connect/listen/I/O failure; underlying details retain their original language.|类型化 URI／TLS／WebSocket／连接／监听／I/O 错误，底层详情保留原语言。
BrokerShared|Shared broker registry, router, stores, auth/ACL services, configuration, and counters for connection actors.|连接 Actor 共用的 broker 注册表、路由、存储、认证／ACL、配置与计数器。
BrokerSharedBuilder|Assemble broker services; development allow-all defaults require explicit production policy replacement.|组装 broker 服务；生产环境须显式替换开发用全部放行默认策略。
BrokerConfig|Broker resource limits, queue bounds, authentication requirement, persistence, timers, and production-safety check.|broker 资源限制、队列边界、认证要求、持久化、定时器及生产安全检查配置。
OverflowPolicy|Bounded-queue behavior: disconnect, drop new, or drop old; online DropOld limitations are documented.|有界队列行为：断连、丢新或丢旧；在线 DropOld 限制见架构与合规说明。
StoreBackend|Choose default in-memory storage or feature-gated redb persistence.|选择默认内存存储或受 feature 控制的 redb 持久化。
accept_loop|Accept plaintext TCP streams and start broker connection actors on the supplied shared services.|接受明文 TCP 流并使用指定共享服务启动 broker 连接 Actor。
accept_loop_tls|Accept through the transport listener and continue after per-connection TLS/WS handshake failures.|通过传输监听器接受连接，单连接 TLS／WS 握手失败后继续监听。
run_connection|Drive one broker connection through version probing, authentication, session actions, routing, and teardown.|驱动单条 broker 连接的版本探测、认证、会话动作、路由与清理。
sweep_once|Sweep expired sessions, offline messages, and retained values using caller-supplied time; return purge counts.|按调用方提供的时间清理过期会话、离线消息和保留值，返回清理计数。
Authenticator|Pluggable CONNECT and enhanced-AUTH decisions; project defaults reject unimplemented challenges.|可插拔 CONNECT 与增强 AUTH 决策，未实现的挑战默认拒绝。
Acl|Authorization hooks for publish/subscribe access; supply an explicit production policy.|发布／订阅访问授权钩子，生产环境须提供明确策略。
AllowAllAuth|Development authenticator allowing ordinary connections; not a production security policy.|允许普通连接的开发认证器，不是生产安全策略。
DenyAllAcl|Authorization implementation denying all accesses by default.|默认拒绝全部访问的授权实现。
UserListAuth|Exact-match username/password authenticator loaded by the CLI auth-file adapter.|由 CLI 认证文件适配层加载的用户名／密码精确匹配认证器。
SessionStore|Pluggable committed-session persistence and restoration contract.|可插拔的已提交会话持久化与恢复契约。
MessageStore|Pluggable inbound/outbound inflight and message persistence contract.|可插拔入站／出站未确认状态及消息持久化契约。
RetainedStore|Pluggable retained-message storage, matching, and expiry-purge contract.|可插拔保留消息存储、匹配与过期清理契约。
Registry|Broker session registration, identity/takeover, and online/offline lifecycle registry.|broker 会话注册、标识／接管及在线／离线生命周期注册表。
Client|Rust client handle sending commands to a background driver; connect returns before handshake completion.|向后台驱动发送命令的 Rust 客户端句柄，connect 返回不代表握手完成。
ClientConfig|URI, credentials, Will, protocol capabilities, reconnect bounds, offline caps, and transport configuration.|URI、凭据、遗嘱、协议能力、重连边界、离线上限与传输配置。
ClientEvent|Background client events for message delivery, successful connection, disconnect, and publication status.|后台客户端的消息投递、连接成功、断连及发布状态事件。
PublishResult|Immediate send or offline-queue status; do not treat it as broker PUBACK/PUBCOMP confirmation.|立即发送或离线入队状态，不能当作 broker PUBACK／PUBCOMP 确认。
ClientError|Typed connection/subscription/offline/codec/protocol/shutdown failure; inspect variants rather than localized strings.|类型化连接／订阅／离线／编解码／协议／关闭错误，应检查变体而非本地化字符串。
PubArgs|Publish CLI argument model in the mqtt binary; payload sources, QoS, retain, format, properties, and waits.|mqtt 二进制的发布 CLI 参数模型，包括载荷来源、QoS、retain、格式、属性与等待。
BrokerArgs|Broker CLI argument model for listeners, TLS/auth material, configuration, MQTT 5 limits, operations token/TLS options, rate limits, and concurrent-client limits.|broker CLI 参数模型，包括监听地址、TLS／认证材料、配置、MQTT 5 上限、运维令牌／TLS 选项、限速及并发客户端上限。
DEFAULT_MAX_PACKET_SIZE|Default maximum packet size: 1 MiB; defined in mqtt_proto and reused by the codec.|默认最大报文大小 1 MiB，由 mqtt_proto 定义并由编解码器复用。
"""


def main():
    path = Path(__file__).resolve().parents[2] / 'docs/i18n/api.json'
    data = json.loads(path.read_text(encoding='utf-8'))
    descriptions = {p[0]: p[1:] for line in DESCRIPTIONS.strip().splitlines() if (p := line.split('|'))}
    for record in data['rust']:
        record['en'], record['zh-CN'] = descriptions[record['name']]
    for record in [*data['python'].values(), *data['rust']]:
        record['source_sha256'] = api_python.signature_hash(record['en'])
        record['translation_sha256'] = api_python.signature_hash(record['zh-CN'])
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


if __name__ == '__main__':
    main()
