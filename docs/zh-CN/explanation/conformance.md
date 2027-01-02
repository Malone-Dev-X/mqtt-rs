---
title: "协议合规"
lang: zh-CN
description: "MQTT 3.1、3.1.1、5.0 特性与实现路径、回归测试及历史覆盖率的映射。"
tags:
  - docs
status: new
---

## 协议合规

> 每个条目对应实现路径或回归测试。未实现能力与当前环境未验证项分别标注。
> 测试分布：`crates/mqtt-{proto,codec,session,router,broker,client,transport}/` 与集成测试 `crates/mqtt-broker/tests/integration.rs`。
> 本页保留历次实现与验收记录；历史测试数、覆盖率和环境限制不代表新一次复验结果。
> 当前候选的源码提交、完整测试数与验证范围以[发布验证记录](../history/releases.md)为准。

### 帧与编码

| 条目 | 测试 | 状态 |
|---|---|---|
| Remaining Length 4 字节上限、半包、非法序列拒绝 | `malformed_remaining_length_no_panic`（codec 半包/非法 Remaining Length 不 panic）、`invalid_flags_rejected`、`packet_too_large_rejected` | 已覆盖 |
| 固定头低四位 PUBREL/SUBSCRIBE/UNSUBSCRIBE=0010，违者畸形帧 | `invalid_flags_rejected` | 已覆盖 |
| 三种版本的固定头零标志与报文体完整消费 | `zero_required_flags_are_enforced`、`packet_bodies_must_be_completely_consumed_in_every_version` | 独立报文向量 |
| 畸形与协议错误 MQTT 5 报文关闭前发送 DISCONNECT 原因码 | `malformed_packet_receives_disconnect_before_close`、`codec_error_maps_to_v5_reason`、`protocol_violations_send_specific_disconnect_reasons` | 已覆盖；结构错误映射 0x81 Malformed Packet，协议语义错误映射 0x82 Protocol Error，非法 Topic Alias 映射 0x94 Topic Alias invalid，超长帧映射 0x95 |
| 客户端再次发送 CONNECT 或发送服务端专用包时关闭连接 | `second_connect_and_server_only_packets_close_connection`、`inbound_packet_direction_is_enforced_for_both_roles` | 已覆盖；会话按角色拒绝服务端的 CONNECT/CONNACK/SUBACK/UNSUBACK/PINGRESP 与客户端的 CONNECT/CONNACK/PINGREQ/SUBSCRIBE/UNSUBSCRIBE；MQTT 5 先发送 DISCONNECT `ProtocolError`，MQTT 3 直接关闭 |
| 会话层 MQTT 5 关闭发送 DISCONNECT 原因码 | `topic_alias_unknown_empty_topic_closes`、`topic_alias_exceeds_max_closes`、`protocol_violations_send_specific_disconnect_reasons` | 已覆盖；`CloseReason` 映射 `ProtocolError`、`TopicAliasInvalid`、`KeepAliveTimeout`、`ReceiveMaximumExceeded` 或 `QuotaExceeded` 后关闭 |
| PUBLISH QoS=3 → 关闭连接；QoS0 禁 Packet Id | `qos_bits`(proto from_bits=3 拒绝)；QoS0 无 id 由 codec 强制 | 已覆盖 |
| 字符串双字节长度前缀；UTF-8 严格校验；二进制豁免 | `topic_name_rejects_wildcards`, `properties_duplicate_rejected`；UTF-8 校验于 `validate.rs` | 已覆盖 |
| 接收与完整出站报文的独立 Maximum Packet Size 上限 | `packet_too_large_rejected`、`writer_allows_exact_fit_and_rejects_one_byte_over_atomically`、`outbound_default_does_not_inherit_receive_limit` | 入站与出站均覆盖 |

报文长度边界及生命周期覆盖：

- proto 长度测试和 codec `packet_size.rs` 比较 UTF-8／属性长度、Remaining Length 宽度变化、
  精确匹配及拒绝时输出不变。
- Session `tests/packet_size.rs` 与 client `engine/tests/packet_size.rs` 覆盖编号／配额／别名变更前准入；
  重连测试验证较小上限下保留已接受发布的 FIFO，同时允许独立 PUBREL 完成。
- broker `actor/tests/packet_size/` 覆盖实时与 retained 接收方隔离、离线及恢复交换清理、
  注入存储失败、控制响应适配、接收超限，以及 CONNACK 无法容纳时不接管旧连接。
  redb 重启回归验证持久丢弃及后续可容纳消息的完成；共享订阅保持已有接收方选择策略。
- broker 队列准入测试限制字节容量及 DropOld 队列，验证已连接接收方的长度丢弃先于断连与淘汰；
  codec 与客户端关闭回归验证对端二字节上限下的正常 DISCONNECT。
- broker 可配置接收上限（`BrokerConfig.max_packet_size`）由配置校验测试与
  `actor/tests/packet_size/negotiation.rs` 覆盖：默认／自定义 MQTT 5 CONNACK 声明、初始
  CONNECT 与握手后限制、精确命中允许，以及 MQTT 3/5 超限关闭。
- broker `sys_topic/tests.rs` 验证超限 `$SYS` 更新不会占用后续可容纳更新所需的队列位置，
  接收方相互隔离，并在精确匹配边界检查中计入 Subscription Identifier。

### 主题

| 条目 | 测试 | 状态 |
|---|---|---|
| 发布主题禁通配符；过滤器 `#`/`+` 位置 | `topic_name_rejects_wildcards`, `topic_filter_hash_position` | 已覆盖 |
| `a/#` 匹配 `a` 本身 | `topic_filter_matches_hash_parent`, `hash_matches_parent_itself_and_deep` | 已覆盖 |
| `+` 匹配单层（含空层） | `plus_matches_single_layer_including_empty`, `topic_filter_plus_matches_single_layer` | 已覆盖 |
| `$` 主题对首层通配符免疫 | `system_topic_immune_to_leading_wildcards`, `topic_filter_system_isolation` | 已覆盖 |
| 空主题非法 | `topic_filter_hash_position`(空→错) | 已覆盖 |

### QoS

| 条目 | 测试 | 状态 |
|---|---|---|
| QoS1/2 会话重连重放；在线 Tick 不重发（MQTT 5 §4.4） | `online_ticks_never_retransmit_exchanges_but_reconnect_does` | 已覆盖 |
| QoS2 恰好一次：四步握手、接收侧幂等 | `qos2_full_handshake_idempotent`, `qos2_outbound_two_phase`, `publish_roundtrip_all_qos` | 已覆盖 |
| 未知 PUBREL 仍回 PUBCOMP | `unknown_pubrel_still_pubcomp` | 已覆盖 |
| 未知 PUBREC 触发 PUBREL；未知 PUBREL 触发 PUBCOMP | `unknown_pubrec_releases_with_packet_id_not_found`、`unknown_pubrec_pubcomp_counted` | 已覆盖；MQTT 5 返回 Packet Identifier not found（0x92），MQTT 3 省略原因码 |
| 投递 QoS = min(发布, 订阅) | `qos_bits`(proto `QoS::min`)；`send_quota_backpressure_queues` | 已覆盖 |
| QoS0 立即投递不占 inflight | `qos0_immediate_deliver_no_inflight` | 已覆盖 |
| QoS1 出站落盘→PUBACK | `qos1_inbound_persist_deliver_puback` | 已覆盖 |

### 保留与遗嘱

| 条目 | 测试 | 状态 |
|---|---|---|
| 空载荷 + retain=1 删除保留消息 | `empty_retain_payload_deletes_retained` | 已覆盖 |
| 新订阅触发保留投递 | `retained_message_delivered_on_new_subscribe`；Retain Handling 0/1/2 三分支 `retain_handling_1_only_on_new_subscription`（持久会话首订阅 RH=1 收保留、重连重 SUBSCRIBE 同过滤器 RH=1 不再收，ADR-0017） | 已覆盖 |
| 遗嘱随 CONNECT 携带 + 触发 | `connect_with_will_roundtrip_v5`, `connect_returns_connack_success` | 已覆盖 |
| Will Delay 取自 Will 属性，受 Session Expiry 限制。DISCONNECT 0x04 请求发布遗嘱。 | `actor::tests::will_lifecycle`、CLI `persistence::will` | 已覆盖强制终止进程后的 redb 恢复 |
| v3 存活投递 retain=0 | `retained_message_delivered_on_new_subscribe` | 已覆盖 |

#### 重启后的延迟遗嘱

连接断开后，redb 保存待发布的遗嘱、发布者身份和绝对截止时间。停机时间计入延迟。
恢复订阅后，所有监听器共享一次恢复流程。broker 在接受连接前处理已到期的遗嘱，未到期的仅等待剩余时间。
到期前恢复原会话会取消遗嘱。Clean Start 会立即触发旧遗嘱。
发布时使用原身份复查当前 ACL，若权限已被撤销则丢弃遗嘱。

启动恢复与运行期延迟发布均由内置 redb 在一个事务中提交保留消息、符合条件的持久队列、通知 outbox 和遗嘱删除。
路由携带会话代次，事务复查代次、主体与有效期；持久通知按会话合并，仅在版本匹配且队列为空时确认。
各接收者有独立的队列上限，共享全局 outbox 预算。拒绝接收者不会改变其原队列。替换任一存储接口后，联合提交不再生效。
自定义 `MessageStore` 默认逐个接收者写入，可覆盖 `enqueue_recovered` 实现批量提交。

恢复范围限于已提交的延迟遗嘱。发布者仍在线或记录尚未提交时，broker 崩溃可能导致遗嘱丢失。
非持久通知绑定原连接与启动代次，删除提交取得投递权后，仅通过有界通道尝试一次；claim 后崩溃可能丢失。
自定义存储在扇出后、删除记录前崩溃仍可能重投。内存存储仅在进程内有效。
自定义 `SessionStore` 需实现 `save_will`、`list_wills` 和 `delete_will` 才能跨进程恢复。

### 会话与心跳

| 条目 | 测试 | 状态 |
|---|---|---|
| 会话接管（v5 0x8E / v3 关闭） | `session_takeover_closes_old_connection` | 已覆盖 |
| 空 client_id 语义与服务端分配唯一 ID（§3.1.3.1） | `anonymous_clients_get_unique_ids`、`invalid_connect_client_ids_receive_connack_before_close`、`connect_validate_client_id_paths` | 已覆盖；MQTT 3.1 拒绝空 ID，MQTT 3.1.1 无 Clean Session 时以 CONNACK `ClientIdNotValid` 拒绝，MQTT 5 返回 Assigned Client Identifier |
| 客户端在重连时采用 Assigned Client Identifier；非法分配被拒绝 | `reconnect_uses_assigned_client_identifier`、`assigned_identifier_must_match_empty_request_and_be_nonempty` | 已覆盖；空 ID 的 MQTT 5 连接使用服务端分配值重连；非空请求 ID 收到分配或分配值为空时返回 `ProtocolViolation` |
| 客户端跨重启持久化并复用 Assigned Client Identifier | `persisted_assigned_client_identifier_is_reused_after_restart`、`clean_start_clears_persisted_assigned_client_identifier`、`assigned_client_id_round_trips_and_rolls_back_on_save_failure`、`legacy_v2_store_loads_without_assigned_id_and_migrates` | 已覆盖；空 ID 的 MQTT 5 连接持久化分配值以供重连及 `clean_start=false` 重启使用，`clean_start=true` 清除该值，检查点失败回滚，旧格式存储在无分配值时迁移 |
| 不支持的 CONNECT 协议级别返回 CONNACK 后关闭 | `unsupported_connect_protocol_level_receives_connack_before_close` | 已覆盖；可识别协议名（`MQTT`/`MQIsdp`）返回 v5 前格式的 CONNACK `UnsupportedProtocolVersion`（返回码 0x01），与 Mosquitto 一致；未知协议名无 CONNACK 直接关闭 |
| MQTT 3 CONNECT 设置 Password Flag 时必须设置 User Name Flag；MQTT 5 允许仅密码凭据 | `password_without_username_is_rejected_only_before_mqtt5`、`password_without_username_is_rejected_before_mqtt5` | 已覆盖；MQTT 3 无 CONNACK 直接关闭；MQTT 5 连接成功 |
| 客户端拒绝 Clean Start 后返回 Session Present=1 | `session_present_with_clean_start_is_protocol_violation` | 已覆盖；MQTT 3.1.1 与 MQTT 5 握手均以 `ProtocolViolation` 失败 |
| KeepAlive 服务端 1.5× 超时断开 | `server_keepalive_150x_timeout_closes` | 已覆盖 |
| CONNECT 启动服务端计时，订阅流量刷新；客户端按出站活动计时并独立等待 PINGRESP | `silent_connection_expires_without_any_post_connect_packet`、`subscription_traffic_refreshes_the_server_keep_alive_clock`、`engine::tests::heartbeat`、`session::tests::timers` | 已覆盖；PINGRESP 超过一个 Keep Alive 周期未返回即断开 |
| Clean Start / Session Expiry 全组合 | `check_session_expiry_combo`；`clean_start_and_session_expiry_matrix_matches_registry_state`、`clean_start_and_session_expiry_matrix_matches_redb_state` 覆盖 clean_start true/false × 过期缺省/0/60/`u32::MAX` | 已覆盖；redb 重启保留另有专门回归 |

### MQTT 5.0 专项

| 条目 | 测试 | 状态 |
|---|---|---|
| 报文／Will 属性允许集、重复与值域拒绝 | `connack_accepts_response_information_and_capability_properties`, `subscription_identifier_is_subscribe_only_and_single_nonzero`, `every_boolean_property_rejects_two_before_conversion`, `will_properties_have_their_own_allowed_set` | 独立向量覆盖这些边界，不代表协议全集认证 |
| Reason Code 按报文限定合法集；未知原始值拒绝 | `reason_tables_accept_only_the_standard_wire_values`（全部 256 值）、`disconnect_with_will_keeps_its_wire_reason` | 独立报文向量 |
| Receive Maximum 双向流控 | `send_quota_backpressure_queues`, `v5_connack_receive_maximum_and_props_roundtrip`(CONNACK 广播)、`receive_window_drains_queued_delivery_immediately` | 已覆盖 |
| 客户端执行 CONNACK 的 Maximum QoS 及 retain／通配符／共享订阅／订阅标识符可用性，包含缺省值和重连替换 | `mqtt-client/src/engine/tests/capabilities/`；Python `test_server_capabilities.py` 覆盖两种外观和语言、本地拒绝不发包及合法标识符编码 | 已覆盖；Maximum QoS 不限制订阅 QoS，UNSUBSCRIBE 始终可用 |
| 重连降低能力时保留已接收发布状态，且不发送不兼容 PUBLISH | `mqtt-session/src/session/tests/capabilities.rs`、客户端 `capabilities/recovery.rs`：有界队列、顺序、编号、后续兼容重放及 PUBREL 推进 | 已覆盖；不兼容队首等待并持续占用容量 |
| 按 (ShareName, 完整过滤器) 择一（round-robin/sticky） | `shared_identity_includes_the_full_filter`；Trie 删除测试覆盖不存在退订不分配节点、删除后剪枝 | 已覆盖 |
| 共享订阅创建时不投递保留消息 | `shared_subscription_skips_retained_delivery_and_receives_live`、`persistent_shared_subscription_is_snapshotted_for_reconnect` | 已覆盖；活流量路由与持久会话快照保持有效 |
| 订阅选项 No Local 携带 | `no_local_flag_carried_in_result` | 已覆盖 |
| 非法订阅选项按 Protocol Error 处理 | `protocol_violations_send_specific_disconnect_reasons` | 已覆盖；共享订阅 No Local、QoS 3、Retain Handling 3、Subscription Identifier 为 0 或重复均以 DISCONNECT 0x82 拒绝；保留选项位仍按 Malformed Packet 0x81 处理 |
| 重连 inflight DUP=1 重放 | `reconnect_replays_inflight_dup1`, `offline_queue_respects_bound`, `backoff_grows_and_caps` | 已覆盖 |
| Topic Alias 双向（0 非法/超上限/未知别名） | `topic_alias_within_max_delivers`, `topic_alias_exceeds_local_max_closes`, `alias_maps_reset_on_reconnect`（session 双向映射 + 超上限 close，A27）；**broker 接入** `connack_broadcasts_topic_alias_maximum`（CONNACK 广播 `TopicAliasMaximum`）+ `topic_alias_resolved_on_publish`（alias 首映射 + 空主题 alias 解析，ADR-0017）+ `topic_alias_unknown_empty_topic_closes`（未知别名 → 0x82 Protocol Error 关闭）+ `topic_alias_exceeds_max_closes`（0x94 Topic Alias invalid）+ `protocol_violations_send_specific_disconnect_reasons`（零值 → 0x94）+ client `client_engine_v5_connect_carries_capability_properties`（CONNECT 带 TopicAliasMaximum/ReceiveMaximum/MaximumPacketSize/SessionExpiryInterval） | 已覆盖（broker 全链路接入，ADR-0017）；别名零值与超上限以 Topic Alias invalid（0x94）关闭，未知空主题别名以 Protocol Error（0x82）关闭，仅别名的空主题 PUBLISH 在别名解析后再做 ACL 授权 |
| Message Expiry 排队耗时计入 | `replay_offline` 跳 `om.expiry`；保留索引 `expiry_from_props`；`queued_live_delivery_carries_and_decrements_message_expiry`、`remaining_expiry_rounds_partial_seconds_up`、`zero_message_expiry_expires_retained_and_offline_immediately`、`zero_expiry_retained_publish_deletes_without_consuming_quota`、`zero_expiry_retained_publish_deletes_existing_without_quota_rejection`、`zero_expiry_message_does_not_evict_queued_offline_delivery`、`zero_expiry_publish_does_not_evict_redb_offline_queue`；**后台 sweep** `sweep_once`（`purge_expired_offline`+`purge_expired_retained`，`message_expiry_background_purge`）；redb 重开 `reopened_session_and_retained_expiry_remain_expired`、`reopened_offline_expiry_counts_downtime_and_preserves_live_deadline` | 已覆盖（后台 sweep 已实现，ADR-0012）；值 0 立即过期，在线排队投递携带并递减期限；期限仍在未来时剩余秒数向上取整，立即投递不会报告过期 0；零过期发布在保留/离线入队前即丢弃，删除旧保留值且不占配额，也不会驱逐已排队投递；redb 持久化 wall-clock 期限，停机时间计入过期 |
| UNSUBACK 逐条目报告删除结果 | `unsubscribe_reports_removed_and_missing_filters_per_entry`、`no_op_unsubscribe_reports_missing_without_snapshot_commit`、`unsubscribe_repairs_snapshot_filtered_by_acl_restore` | MQTT 5 对已删除过滤器返回 `Success`、不存在返回 `NoSubscriptionExisted`；陈旧快照会被修复，订阅集合一致时跳过提交；MQTT 3 线格式不变 |
| Subscription Identifier 多匹配多标识 | `from_publish` 注入 `Recipient.sub_ids`（`Trie::client_filters` 聚合，A27） | 已覆盖 |
| 投递时以服务端分配覆盖旧 Subscription Identifier | `from_publish_replaces_preexisting_subscription_identifiers`、`from_retained_replaces_preexisting_subscription_identifiers` | 已覆盖；旧持久化保留/出站记录无法转发伪造标识 |
| Retain As Published 活投递 | `from_publish` 按订阅 `retain_as_published` 折 retain（v3 恒 0，A27） | 已覆盖 |
| 重叠订阅 No Local／RAP 选项冲突 | `conflicting_delivery_options_split_recipients`、`overlapping_no_local_delivers_when_another_subscription_allows_it`、`overlapping_retain_as_published_preserves_both_flags` | 已覆盖；冲突选项拆分投递，不再继承其他订阅选项 |
| 客户端向 broker 保留 `$SYS` 主题发布或设置 Will | `reserved_sys_publish_rejected_without_delivery_or_retention`、`reserved_sys_publish_v3_acknowledges_without_delivery`、`reserved_sys_will_is_not_published` | 已覆盖；MQTT 5 返回 PUBACK／PUBREC `NotAuthorized`，MQTT 3 确认但不投递，且不路由、不入队、不保存保留消息 |
| ACL 拒绝发布的确认行为 | `deny_all_acl_denies_publish`、`deny_all_acl_denies_v3_publish_without_disconnect`、`injected_listener_auth_resolves_groups_and_enforces_group_acl` | 已覆盖；MQTT 5 返回 PUBACK／PUBREC `NotAuthorized` 且不断开连接，MQTT 3 完成确认但不投递 |
| Request/Response（Response Topic 透传） | `publish_roundtrip_prop`（Properties 透传 ResponseTopic/CorrelationData，非特殊路径，A27） | 已覆盖 |
| AUTH 编码 | `auth_data_uses_the_authentication_data_property_without_a_payload`；codec 仅允许 0x00/0x18/0x19 | Authentication Data 为属性而非载荷；角色和顺序由连接 Actor 校验 |
| 首次增强认证（§3.15 / §4.12） | `mqtt-broker/tests/integration/enhanced_auth/` 和 `mqtt-client/src/engine/tests/authentication/` 覆盖零轮／多轮数据、最终证明、回调前方法／原因码／顺序拒绝、固定期限、取消、并发交换、重连，以及接管前按客户端上限检查完整 AUTH／CONNACK 长度 | 本地 TCP 及 Rust broker／client 往返已覆盖。失败保留旧连接、Session 和客户端排队发布。`interop_auth` 已通过 Mosquitto 2.0.18 `mirror` 验证。Python 客户端通过 `set_enhanced_auth` 配置回调。 |
| 已建立连接的重认证（§3.15 / §4.12） | `mqtt-broker/tests/integration/authentication/`：成功 CONNACK 回显 CONNECT 的认证方法，未提供时省略；每轮 AUTH 必须携带原认证方法；客户端 Success、游离 Continue 和重复发起在调用认证器前拒绝；覆盖多轮成功、拒绝、普通报文流转和重连重置 | 仅本地 TCP。Rust 和 Python 客户端通过 `reauthenticate` 发起交换，`auth_challenge` 通过 `AuthReply` 返回挑战或最终数据。协议错误发送 DISCONNECT 0x82，策略拒绝发送 0x87。 |
| 不允许属性逐消息拒绝（§3.1.5） | `disallowed_property_on_publish_rejected`（PUBLISH 带 SessionExpiryInterval→`PropertyNotAllowed`）+ `validate_packet_properties`（12 组 OASIS 允许集，A27） | 已覆盖 |
| Response Topic 属性拒绝通配符 | `property_value_ranges_are_validated`、`response_topic_wildcards_rejected_on_decode` | 已覆盖；`+` 与 `#` 按协议错误（0x82）拒绝 |
| 客户端本地校验出站 PUBLISH 属性 | `invalid_publish_properties_never_reach_peer` | 已覆盖；仅限服务端的 Subscription Identifier、非法属性 ID／值及通配 Response Topic 在发包前拒绝 |
| 客户端本地校验出站 Will 属性 | `invalid_will_properties_fail_before_network` | 已覆盖；非法 Will 属性 ID／值在连接网络前拒绝 |
| 客户端 PUBLISH 携带仅限服务端的 Subscription Identifier | `client_publish_with_subscription_identifier_is_protocol_error` | 已覆盖；MQTT 5 返回 DISCONNECT 0x82、关闭连接且不路由、不保存保留消息 |
| Payload Format Indicator 值>1 拒绝 | `payload_format_indicator_gt_1_rejected` | 已覆盖；大于 1 的值按 Protocol Error（0x82）拒绝 |

### 背压与离线

| 条目 | 测试 | 状态 |
|---|---|---|
| 溢出策略不阻塞 fanout（try_send） | `deliver_online` 按 `OverflowPolicy` 分派并统计拒绝次数 | 已覆盖 |
| 慢消费者断连（默认 Disconnect） | 队列配额耗尽时，MQTT 5 尝试发送 DISCONNECT `0x97`，MQTT 3.1.1 关闭连接（ADR-0007） | 已覆盖 |
| 持久会话离线队列 + 重放 | `offline_queue_replayed_on_reconnect`（integration，A26） | 已覆盖 |
| 离线队列字节上限 | `offline_queue_byte_cap_enforced`（cap 50B 入队 2 条，§7/A2） | 已覆盖 |
| 离线真 DropOld（选择性丢最旧） | `offline_dropold_keeps_newest`（`VecDeque` 满时丢队首保留最新，ADR-0007/0011） | 已覆盖 |
| 在线 DropOld（选择性丢最旧） | `routing_evicts_oldest_online_delivery_under_drop_old`、`registry::delivery_queue` 条目／字节淘汰测试 | 已覆盖 |
| 遗嘱异常断开触发 / 正常抑制 | `will_published_on_abnormal_close`（integration，A25） | 已覆盖 |
| 每会话订阅上限 `max_subscriptions`（新过滤器达上限拒） | `subscription_cap_denies_new_filter`（cap=2：第 3 个新过滤器 SUBACK `UnspecifiedError`、同过滤器重订阅不受限，§7/A2 资源上限真实强制） | 已覆盖 |
| 每 broker 并发客户端上限 `max_clients`（达上限拒连） | `max_clients_rejects_new_connection`（cap=1：第 2 连接 CONNACK `ServerUnavailable` + EOF，§7/A2 资源上限真实强制） | 已覆盖 |

> **原因码与资源上限校验**：
>
> - SUBACK/UNSUBACK 原因码校验统一走 proto SSOT（`ReasonCode::validate_for`）：原 codec 硬编码
>   `{0,1,2,0x80}`，无法解码 broker 因 ACL 拒绝订阅而回发的 `NotAuthorized`（0x87）；现委托
>   `validate_for(Suback/Unsuback)` 并保留原始码回环守卫（未知码仍拒绝）。测试
>   `connect_rejected_by_authenticator_closes_v5` / `deny_all_acl_denies_subscribe`。
> - 编码侧：QoS>0 且缺少 Packet Id 的 PUBLISH 现在直接拒绝（`CodecError::Malformed`），不再静默
>   产出无效的 wire 帧。测试 `publish_qos_gt0_without_packet_id_rejected` /
>   `publish_qos0_with_packet_id_still_encodes`。
> - 资源上限强制：`max_subscriptions`（每会话订阅）与 `max_clients`（并发连接）此前只做配置声明
>   和 `>0` 校验，actor 未实际执行；现分别于 `handle_subscribe` 与连接注册处强制。

> **历史实现记录（增强认证、离线 DropOld、WS 监听）**：
>
> - **Enhanced Auth 挑战/应答**：`enhanced_auth_continue_keeps_connection` /
>   `enhanced_auth_reject_closes_connection` 使用自定义 `Authenticator` 覆盖 `auth_challenge` 的
>   Continue/Reject 分支，并修复 codec `encode_auth` 空属性段漏写 0x00、proto `validate_for(Auth)`
>   漏 0x8C 两个缺陷。
> - **DropOld**：离线队列使用 `VecDeque` 丢弃最旧消息；在线投递队列同样按策略淘汰最旧条目，
>   不再退化为 DropNew。
> - **WS 服务端监听**：`transport::Listener::Ws/Wss`、`accept_ws_mqtt`（校验 `mqtt` 子协议）与泛型
>   `WsByteStream` 接入 CLI broker（`ws_listen_serves` / `ws_broker_roundtrip`，ADR-0010）。
> - 当时未验证项：跨 broker 互操作、SLO 压测、跨平台 wheel，以及仅接入 CI 的
>   llvm-cov、cargo-deny、fuzz、24h soak。redb 未做真实崩溃注入（kill -9）与 SLO 级持久化吞吐压测。
>   盘上 wall-clock 期限在重开时恢复会话、离线与保留消息的过期时刻并计入停机时间
>   （`reopened_session_and_retained_expiry_remain_expired`、
>   `reopened_offline_expiry_counts_downtime_and_preserves_live_deadline`）；宿主时钟变更会影响重建后的期限。

> **历史实现记录（redb 持久化与过期清理，ADR-0012）**：
>
> - **入站跨崩溃持久化**：redb 持久化后端（feature `redb-store`）由 `RedbSessionStore` /
>   `RedbMessageStore` / `RedbRetainedStore` 将会话、出站 in-flight、入站状态与保留消息 4 类数据写盘，
>   经 `BrokerConfig.store_backend` 选用；`persist` 的 `PR::Inbound` 由仅计数改为 `put_inbound`
>   （`redb_stores_survive_restart` 证明跨重启保留）；默认内存后端不变，redb 为可选 feature。
> - **Message Expiry 后台清理**：`sweep_once` 增加 `purge_expired_offline`（按 `OfflineMsg.expiry`
>   清理离线 `VecDeque` 并重算 `offline_bytes`）与 `RetainedStore::purge_expired_retained`；
>   `enqueue_offline` 捕获 `expiry_from_props`，使离线消息携带过期时刻
>   （`message_expiry_background_purge`）。

### 测试分层

当前 workspace 门禁使用全特性与锁定依赖；按名安全回归必须实际执行通过的测试，
空匹配视为门禁失败。依赖策略检查同时执行来源、许可证与安全通告检查。
PowerShell 探测脚本 `check-workers.ps1`、`check-workers-default.ps1` 和
`bench-regress.ps1` 打印观测值供人工诊断，其退出码不证明线程数或吞吐已验收。

> **当前 CI 复核（2026-12-06）**：默认 feature 的 workspace 测试之外，新增
> `cargo test -p rs-mqtt-broker --features redb-store --locked`，执行可选持久化回归。
> 短时 fuzz 已接入普通门禁；不可达的 `nightly-fuzz` / `soak` 任务已移除。
> 本地连续长跑改用 Linux（含 Ubuntu WSL）的 `scripts/longrun.py`，保留固定二进制、
> 源码校验和、日志和资源采样。只有结果记录某阶段完整执行 86400 秒后，才算该阶段
> 的 24h 验证完成。

| 条目 | 测试 / 配置 | 状态 |
|---|---|---|
| 单元（proto/codec/session/router） | 各 crate `#[cfg(test)]`（早期记录为 88 例全绿，非当前总数） | 已覆盖 |
| 属性测试 proptest 编解码往返 | codec `roundtrip_*`（v3/v5 全报文） | 已覆盖 |
| 模糊 fuzz 冒烟 | `fuzz/fuzz_targets/codec_decode`；nightly 工具链、默认 ASan，失败即红 | 本机 60 秒冒烟通过；连续 24h 结果单独记录 |
| 集成（进程内 broker + 真实 TCP） | `tests/integration.rs`（connack/pub-sub/retained/qos1/qos2/will/offline/takeover/v5-props） | 已覆盖 |
| 混沌①随机断连/重连 | `chaos_reconnect_no_session_loss` | 已覆盖 |
| 混沌②乱序/重复报文 | `chaos_duplicate_reordered_acks`（重复 PUBLISH dup + 未知 PUBREL/PUBCOMP 不 panic） | 已覆盖 |
| 混沌③慢消费者 + 溢出 | `chaos_slow_consumer_overflow`（outbound_queue=2 + DropNew，洪泛不阻塞） | 已覆盖 |
| 混沌④接管竞争 | `chaos_takeover_contention`（同 id 4 连接，前 3 关闭、最新存活） | 已覆盖 |
| 混沌⑤QoS2 恰好一次 | `chaos_qos2_exactly_once`（重复 QoS2 PUBLISH → 订阅者恰 1 次） | 已覆盖 |
| 浸泡 24h（RSS<5%/fd=0） | `scripts/longrun.py`：比较预热末尾和测量末尾的 RSS 中位数，活跃 fd 不变，退出后回落至空载基线 | 以本地完整结果为准；参考硬件 SLO 仍未验证 |
| 持续负载「无泄漏/无无界增长」（本地可跑） | `crates/mqtt-broker/examples/soak.rs`：纯引擎 Router+Session 灌入 100k 消息 × 400 订阅者（字面/+/#/共享混合，QoS1），断言路由 distinct 过滤器数恒定（508→508）+ 会话 inflight 峰值 ≤ 配额（0≤32）→ 无状态增长/无死锁；release 数秒 | 已覆盖（本环境实跑 PASS） |

#### 本地连续 fuzz 与 soak

在 Linux 仓库根目录执行。所有模式需要稳定版 Rust/Cargo；以下命令使用 `uv` 运行脚本。
`both` 和 `fuzz` 还需要 nightly、cargo-fuzz、支持 C++11 的编译器及 sanitizer 支持；
`soak` 只构建 CLI，不需要 fuzz 工具链。

| 模式 | 阶段 | 命令 | 工具链 |
|---|---|---|---|
| `both` | fuzz 后接 soak，各运行 `--duration` 秒（默认 86400） | `uv run --no-project python scripts/longrun.py --mode both` | 稳定版 + nightly、cargo-fuzz、C++11 编译器、sanitizer |
| `fuzz` | 仅 fuzz，运行 `--duration` 秒 | `uv run --no-project python scripts/longrun.py --mode fuzz` | 稳定版 + nightly、cargo-fuzz、C++11 编译器、sanitizer |
| `soak` | 预热后仅测量 soak，默认测量 86400 秒 | `uv run --no-project python scripts/longrun.py --mode soak` | 稳定版；不需要 nightly 或 cargo-fuzz |

`both` 的两个阶段串行执行，各默认持续 86400 秒。soak 建立 1000 个发布连接和 1 个订阅连接，
请求速率为每秒 10000 条，预热 60 秒后测量 24h。这属于本地稳定性证据，不能作为
参考硬件吞吐、投递率或 P99 SLO 的证明。

bench 订阅端收到初始 Connected 和成功 SUBACK 后才报告就绪。干净会话重连后，
会重新订阅 `bench/+` 并等待 SUBACK，重连次数不累加到启动订阅连接数。
真实 broker 回归 `subscriber_restores_subscription_after_server_disconnect` 验证投递恢复。
该恢复不保证 QoS 0 无丢失，发布／投递连续 30 秒停滞的门禁继续生效。

soak 驱动启用连接生命周期日志，并重定向到负载日志文件，以便在失败后调查断线与重连。
`delivery_audit` 记录全程报表的 `published × fanout − delivered` 差值、订阅端重连次数和慢消费者断开请求数；
差值仍作为审计数据记录，不要求为零。仅当每个订阅端按顺序各连接、断开一次，且没有重连或慢消费者断开请求时，
`uninterrupted` 才为真。soak 驱动为 broker 进程设置
`RUST_LOG=info,mqtt_broker::registry::connection=debug`，`subscriber_slow_disconnect_requests`
单独统计日志中的订阅端慢消费者断开请求。
负载排空后，`delivery.json` 保存全程流量、投递审计和回收后的资源采样；即使 bench、排空、RSS、活跃
fd 或连续性检查失败也会保留。`uninterrupted=false` 会使 soak 失败；运行状态和错误以 `result.json` 为准。
门禁基于 broker 日志事件推导连续性：运行期中途断开且无日志事件、无重连的情况当前不可观测
（bench 订阅任务在连接丢失时以错误退出，运行仍会在 bench 退出检查处失败）；若 bench 增加
自动重连或容忍模式，须重新推导该门禁。

强制终止可能使 `result.json` 停留在 `preparing` 或 `running`。在 Linux 上使用
`python3 scripts/longrun_status.py <output-directory>` 只读检查，不改写证据。
新运行记录启动标识和进程启动时钟，以区分原进程与复用的 PID；旧证据可使用
`start-audit.json` 中匹配的驱动进程记录。
`orphaned` 表示原进程已经退出但没有终态记录；`unknown` 表示无法核实进程身份，包括不同启动环境下的检查。
检查程序仅对记录为 `passed` 的结果返回零；归档、产物哈希、负载进程清理和发布验收仍须独立核对。
broker 请求断开慢消费者时，`broker.log` 会记录客户端 ID、拒绝原因、原因码、队列深度与容量。
将 `unix_ms / 1000` 与 `metrics.jsonl` 中的 `time` 对齐。拒绝入队到记录日志之间，队列深度可能变化。
非终端运行不输出动画进度。

命令打印的 `target/longrun/<UTC timestamp>/` 目录保留固定二进制、SHA-256 清单、
构建和负载日志、fuzz corpus/crashes、`metrics.jsonl` 与 `result.json`。
非零退出、提前退出、无效负载报告、RSS 增长达到 5%、活跃 fd 变化或退出后未回落，
均判失败。`preparing`、`running` 仅表示进度，`passed` 才表示完成。
完整执行期间须保持机器和 WSL 运行；缩短时长和连接数只能验证驱动，不能替代 24h 长跑。

### 客户端确认与连接回归（2026-12-09）

| 契约 | 实现 | 回归覆盖 |
| --- | --- | --- |
| 退订收到匹配的成功 UNSUBACK 才完成，确认等待上限为十秒 | 客户端引擎区分 SUBACK 与 UNSUBACK 等待项；MQTT 3 接受无原因条目，MQTT 5 接受 Success 或 No Subscription Existed；拒绝、原因条目数不符、写入失败、超时及断连均返回错误 | `mqtt-client/src/engine/tests/subscriptions/unsubscriptions.rs`；Python `test_unsuback.py` 覆盖两种客户端、协议别名、延迟确认、拒绝及并发消息消费 |
| 接收报文上限与心跳遵循配置和协商结果 | 全部协议版本的接收编解码器使用 `ClientConfig.max_packet_size`；MQTT 5 Server Keep Alive 覆盖请求周期，包含零值 | `mqtt-client/src/engine/tests/negotiation.rs` |
| 发送上限拒绝新请求并延后已接受消息重放 | CONNACK 独立配置 writer 与 Session，不改变接收编解码器；省略表示 `u32::MAX`，零值非法 | 客户端报文长度与发布重连测试、Session 报文长度测试 |
| Topic Alias 上限与映射只属于单个连接的单个方向 | CONNECT 与 CONNACK 上限独立；别名零值与超上限使用 Topic Alias invalid（0x94），未知空主题别名使用 Protocol Error（0x82）；入站别名在投递或存储前解析并移除；重连清空双向映射 | `mqtt-session/src/session/tests/aliases.rs`、`mqtt-broker/tests/integration/aliases.rs` 及客户端协商测试 |
| 入站畸形／协议错误关闭前发送 MQTT 5 DISCONNECT 原因码 | `malformed_inbound_frame_sends_disconnect_malformed_packet`、`session_protocol_error_sends_disconnect_protocol_error`、`topic_alias_invalid_sends_disconnect_topic_alias_invalid`、`inbound_oversize_sends_disconnect_only_when_the_peer_limit_permits_it` | 已覆盖；codec `v5_reason` 与 session `CloseReason` 映射 DISCONNECT 0x81/0x82/0x94/0x95；对端 Maximum Packet Size 容纳不下关闭包时不发送 |
| 持久化订阅恢复遵循当前 CONNACK 能力 | `capabilities_omitted_on_reconnect_restore_defaults`、`restore_skips_subscriptions_unsupported_by_current_capabilities` | 已覆盖；CONNACK 关闭共享、通配符或 Subscription Identifier 能力时保留本地订阅，等待后续兼容连接恢复 |
| WS/WSS 以 `mqtt` 子协议传送 MQTT 二进制数据 | 服务端支持逗号列表与重复头字段，缺少 `mqtt` 返回 HTTP 400；客户端拒绝缺少子协议选择的响应；字节流拒绝文本消息，空读取缓冲立即完成 | transport WebSocket/stream 测试；`mqtt-broker/tests/integration/websocket.rs` 实测本地 WS 与验证证书的 WSS、三个协议版本、QoS 0/1/2、订阅及退订 |

这些检查属于本地回归验证；公网 broker TCP／TLS／WS／WSS 结果见[互操作](interop.md)
（2026-12-14，72/72）。完整增强认证（算法由应用提供，CLI 无增强认证回调或重认证命令）与长期
生产 SLO 验证仍受上文限制。

### 历史覆盖率记录

> **约定说明**：crate 目录约定（logic 文件纯净，测试代码位于同级 `src/**/tests.rs`）
> 起，`cargo llvm-cov` 的「crate 行覆盖率」按 **lib 目标** 度量，不含仅含测试代码的文件。
> 因此以下数值为 lib 逻辑的行覆盖率；core crate 的逻辑文件覆盖高（见括号）。

| crate | 历史行覆盖率 | 目标（≥90%） | 历史状态 |
|---|---|---|---|
| mqtt-proto | 85.94% | ≥90% | ⚠️ 註：proto 逻辑文件高（packet 100% / properties 91.5% / qos 95.7% / reason 100% / topic 89.1%，lib 层承担 crate 级接缝）；crate 级行指标不含 test-only 文件（约定），需按新指标重新评估 |
| mqtt-session | 96.14% | ≥90% | ✅（状态机边界：配额关连/未知 ACK/PINGREQ/别名双向/keepalive） |
| mqtt-router | 96.65% | ≥90% | ✅（client_filters/collect、非 # 退订、prune plus、QoS 聚合、共享择一） |
| mqtt-codec | 97.96% | ≥90% | ✅（15 报文 × v3/v5 + 全 error 分支 + 版本保真 + panic-free fuzz + 公共 API 面） |

- 补测：proto +8 test module / codec 累计 +55（`mod coverage` + 版本保真 + panic-free fuzz + 公共 API 面）/ session +3；修真 codec bug `take_u8` 不 advance。
- codec 行覆盖率历史记录为 **83.99% → 97.95%**，达到当时 ≥90% 的目标：
  补 `error.rs`（`v5_reason` 全变体）与 `lib.rs`（`version`/`Encoder`/`Decoder`/`frame_len`/`decode_bytes`）覆盖 +
  v3.1.1/v5 版本保真收紧（SUBSCRIBE 保留位、CONNACK 标志位、SUBACK/UNSUBACK 原因码）+ 解码器不 panic 基线（随机 fuzz + 穷举截断前缀）。
- 门禁以 `cargo llvm-cov`（WSL 或 Windows + llvm-tools 均可）行指标度量；本仓 Windows 实测 `cargo llvm-cov -p rs-mqtt-codec` = 97.95% 行 / 100% 函数。

### CLI 契约

| 条目 | 实现 | 验证 |
|---|---|---|
| 六子命令 broker/pub/sub/bench/config/auth-hash（另含 completions） | `crates/mqtt-cli/src/{broker,publisher,sub,bench,config,auth_hash}.rs` | `cargo test --workspace`（CLI 单测 + 集成） |
| 全局 `-u/--uri`/`-p/--profile`/`-q/--quiet`/`-v/--verbose` | `crates/mqtt-cli/src/main.rs` Cli | 实跑 help 核验 |
| 管道纪律：stdout 仅业务数据，日志/状态 stderr，`--quiet` 零元 | clap 模型 + tracing to stderr | 管道 sub hexdump 无 ANSI（无 `--color` 时） |
| 终端着色 `--color auto|always|never`，stdout/stderr 分 TTY 检测，管道纯文本；`NO_COLOR`/`TERM=dumb` 环境信号（存在即生效，优先于 always，CLI 规范 §4） | `style.rs` 经 `console`（`Style`+`force_styling`，`enabled_with`/`auto_disabled_by_env` 门控），`main.rs` 全局 `--color` | `style::tests`：`auto_mode_disabled_by_env_signal`/`env_signal_wins_over_always`；`--color always` 管道有 ANSI；未指定无 ANSI |
| 载荷格式 raw/json/hex/base64；sub 元信息 topic/qos/retain | `crates/mqtt-cli/src/format.rs`，`sub.rs::meta` | CLI 集成测试 |
| 退出码 0/1/2/3/4（3 连接失败 / 4 协议错误为项目自定义，文档化+测试覆盖） | `crates/mqtt-cli/src/exit.rs` `CliError::exit_code` | `error::tests::exit_code_mapping` + 实跑：`--qos 9`→2，不可达连接→3，成功→0 |
| 无参数 → 简洁帮助 + 示例（clig.dev；用法错误语义：rc 2，提示写 stderr） | `main.rs` `arg_required_else_help` + `about` 示例 | `cli::no_arg_shows_concise_help_with_examples` |
| 非 TTY 不刷动画（CLI 规范 §4）：bench 进度经 `indicatif`，仅 stderr TTY、环境未禁用且非 `--quiet` 时显示；否则 `ProgressDrawTarget::hidden()` 完全静默 | `bench.rs`（`indicatif::ProgressBar`）+ `style::stderr_is_tty`/`auto_disabled_by_env` | `cli::bench_no_color_disables_progress_animation`（NO_COLOR：无 `\r`/ANSI） |
| B8 `mqtt bench` 多进程门（B）：`--processes N` 父进程 spawn N 个 `--processes 1` 子进程（`std::process::Command`），各子 rc 必须成功，合并报告（`process N: published/delivered/dropped` + `bench merged` 合计行）经 stdout；`fanout` 与 `subscribers` 语义分离（`expected = published × fanout`，缺省 fanout = subscribers） + `--generate` 随机流（Xorshift PRNG 零依赖，随机 topic + 随机载荷，`PublisherCfg` 结构体封装） | `bench.rs`（`BenchArgs`/`run_multi`/`parse_u64_line`/`PublisherCfg`） | `crates/mqtt-cli/tests/bench_gate.rs`（spawn broker：单进程 rc 0 含 `subscribers:`/`published:`/`delivered:`；多进程 rc 0 含 `bench merged (multi-process)`/`processes: 2`/`published_total:`；`--generate` rc 0 + `bench report` + 报告含 `(random)`） |
| 交互输入（CLI 规范 §2）：`pub` 无载荷来源时，stdin 为 TTY 且非 `--quiet` 经 `dialoguer` 提示输入（提示写 stderr：`interact_text` → `Term::stderr()`）；非交互环境缺输入 → 用法错误（rc 2），不得阻塞 | `publisher.rs`（`dialoguer::Input`，`-q`/非 TTY 门控） | 源码核验（dialoguer 0.12 `input.rs` 提示经 stderr）+ `cli::missing_required_arg_exits_2`（非交互缺参 rc 2） |
| 应用层诊断（CLI 规范 §2/§5）：顶层错误经 `miette` 图形化渲染写 stderr；退出码用 `std::process::ExitCode`；库层保持 `thiserror` | `error.rs`（`CliError` 派生 `Diagnostic`），`exit.rs`/`main.rs`（`miette::Report`+`set_hook`） | `cli::connect_failure_exits_3_with_hint`（`× connect failed` 图形诊断 + hint，rc 3） |
| BrokenPipe 不 panic（CLI 规范 §3）：业务输出经 `output::emit_line` 写 stdout，管道关闭停止输出并正常收尾 | `crates/mqtt-cli/src/output.rs`，`sub.rs`/`bench.rs` 业务行 | 源码核验（sub 管道提前关闭 → break，rc 0） |
| Broker HTTP/HTTPS 运维端点（`ops_listen`、`--ops-listen`、令牌/TLS、`/api/v1` 管理） | `mqtt_broker::ops`、broker CLI | `crates/mqtt-broker/tests/ops_http.rs`、`crates/mqtt-cli/tests/ops.rs`：健康／就绪、Prometheus 标签与 `$SYS` 样本、HEAD/404/405/400、超长／畸形隔离、绑定／令牌／TLS 失败顺序、Bearer 保护、HTTPS、客户端／会话／保留消息管理与实时指标 |
| 原生 OTLP/HTTP 导出（`[otlp]`） | `mqtt_broker::otlp`、broker CLI | `crates/mqtt-broker/src/otlp/tests.rs`、`crates/mqtt-cli/tests/observability.rs`、`scripts/operations_smoke.py`：protobuf 指标／日志／链路、header／脱敏、失败隔离与启动校验 |
| 认证/ACL 用户组、注入式外部认证器与依赖文件热重载 | `crates/mqtt-broker/src/{auth,auth_file,acl_file,broker_shared/security}.rs`、CLI 重载循环 | `crates/mqtt-broker/src/acl_file/tests.rs`、`auth_file/tests.rs`、`broker_shared/tests.rs`、`tests/integration/security.rs`、`crates/mqtt-cli/tests/reload.rs`、`examples/external_auth.rs` |
| 连接失败人话提示（clig.dev）：pub/sub/bench 连接错误（退出码 3）附下一步建议 | `exit.rs` `report_client` | `cli::connect_failure_exits_3_with_hint`（错误 + hint 写 stderr，rc 3） |
| Shell 补全（CLI 规范 §7）：`mqtt completions bash\|zsh\|fish\|powershell`，脚本写 stdout、零日志污染 | `crates/mqtt-cli/src/completions.rs`（clap_complete） | `cli::completion_scripts_stdout_only`（4 shell：rc 0、stdout 非空、stderr 零污染） |
| CLI 验收集成测试（CLI 规范 §8：成功/错误/流隔离/非 TTY 降级/NO_COLOR/补全/参数错误） | `crates/mqtt-cli/tests/cli.rs`（spawn 构建产物 + 子进程 broker，7 用例） | `cargo test -p rs-mqtt-cli --test cli`（7/7） |
| Release 分发（CLI 规范 §6）：`[profile.release]` `strip=true` + `lto=true` | 根 `Cargo.toml` | release 构建实跑 |

### 客户端认证、遗嘱与类型存根

| 条目 | 实现 | 验证 |
|---|---|---|
| E1：`ClientConfig.will: Option<LastWill>` + `set_will` 构造器；engine 在 CONNECT 携带 `connect.will = cfg.will.clone()` | `crates/mqtt-client/src/config.rs`（`will` 字段 + `set_will`）、`crates/mqtt-client/src/engine.rs`（`connect_once`） | `engine::tests::set_will_builder_sets_config_field`（`cargo test -p rs-mqtt-client`） |
| E2：Python `Client`/`AsyncClient` 构造参数 `username`/`password`/`will(topic,payload,qos,retain)` + Paho 风格 `username_pw_set`/`set_will` | `crates/mqtt-py/src/sync_client.rs`（`parse_will`，`pub(crate)` 复用）、`crates/mqtt-py/src/async_client.rs` | `crates/mqtt-py/tests/test_connect_enhance.py`（pytest；本机 broker allow-all auth） |
| E3：.pyi 投放 = 单一源 `crates/mqtt-py/pyrs_mqtt.pyi`（手工维护的公开 typing surface；§10 文档），wheel `pyrs_mqtt/__init__.pyi` 与其一致（实测）；前有 pyo3-stub-gen + maturin generate-stubs 流（经 experimental-inspect，现已移除，见下文登记线） | `crates/mqtt-py/pyproject.toml` `[tool.maturin] module-name`、`crates/mqtt-py/pyrs_mqtt.pyi` | 状态：`maturin build` 缺省构建（无 --generate-stubs）已实测，wheel 内 stub 含 278 行（Message/Client/AsyncClient/Events/single/multiple 等）；`uv pip install` 后 `import pyrs_mqtt` OK |

> **登记线（2026-11-25）**：`experimental-inspect` 已启用并移除——
> pyo3-stub-gen 0.23.3 在 abi3-py39 地板下编译失败（`PyEncodingWarning` 被 pyo3 0.30.1 隐藏，`#[cfg(Py_3_10)]`），
> 因此移除了该生成依赖，改为手工维护公开 `.pyi`；此处保留编译失败的历史背景。

### Python 回调、连接参数与 broker 功能

| 条目 | 实现 | 验证 |
|---|---|---|
| A1 Python 回调集（`on_connect`/`on_publish`/`on_subscribe`/`on_disconnect`/`on_log`） | `crates/mqtt-py/src/callback.rs`（GIL 安全调用、异常不击穿 Rust 侧）+ `shared.rs` 回调槽位 + `sync_client.rs`/`async_client.rs` 接线 | `crates/mqtt-py/tests/test_a1_callbacks.py`（12 用例，pytest；同步 + 异步 Client，含异常安全用例） |
| A2 Python 连接/重连/TLS（`connect_timeout`/重连参数/`tls_set`） | `Client`/`AsyncClient` `set_connect_timeout`/`reconnect_delay_set`/`tls_set` + `ClientConfig.transport_config`（`mqtt-transport::TransportConfig`：CA/客户端证书/私钥）经 `engine.rs::connect_once` 透传 | `crates/mqtt-py/tests/test_a2_connect.py`（12 用例，含 `test_tls_set_with_broker`）+ `crates/mqtt-py/tests/test_tls.py`（4 用例：单向 + mTLS 客户端证书往返 / 无证书零投递）+ 源码核验 `crates/mqtt-client/src/{config,engine}.rs` |
| A3 Python 一次性 helper（`publish.single`/`multiple`） | `crates/mqtt-py/src/publish_helper.rs`（临时 Client：connect→publish→disconnect；支持 `connect_timeout`） | `crates/mqtt-py/tests/test_a3_helpers.py`（10 用例，pytest） |
| A4 Broker `$SYS` 主题（`$SYS/#` 连接数/消息计数） | `crates/mqtt-broker/src/sys_topic.rs`（系统主题路径 + 后台发布循环）+ `broker_shared.rs` 4 原子计数器（actor 扇出/路由处递增） | `sys_topic_subscribable_and_delivers_metrics`（`crates/mqtt-broker/tests/integration.rs`） |
| A5 MQTT 3.1（协议名 `MQIsdp`/级别 3） | `mqtt-proto::ProtocolVersion::V31` 协商（`("MQIsdp", 3) → V31`，非法组合拒绝）+ `mqtt-codec` V31 编解码（v3 body 无属性段，往返保留 V31）+ broker 接受 3.1 客户端 | `version_negotiation`（proto）、`v31_connect_wire_probe`（codec wire 识别）、`mqtt31_client_connect_and_roundtrip`（broker 集成：3.1 客户端端到端订阅/发布往返） |
| A6 原生 asyncio 客户端 | `AsyncClient` 的 connect/publish/publish_properties/subscribe/subscribe_many/unsubscribe/disconnect 为原生协程；`Events.next()` 可 await，`Events` 支持 `async for`；同步配置／访问器与 `Client` 保持不变 | `test_async_client.py`、`test_async_awaitables.py`、`test_suback.py`、`test_unsuback.py`、`test_i18n.py`：await／async for 往返、事件循环响应、取消／超时、并发 gather、重连与本地化错误 |
| PyCause cause 链：Python 异常携带 thiserror `source()` 链（逐级 `__cause__`，"The above exception was the direct cause"）；跨线程通道载荷 `String` → `AnyError`（`Box<dyn Error + Send + Sync>`，断链点前移为零） | `crates/mqtt-py/src/callback.rs`（`AnyError`/`QosParseErr`/`attach_cause_chain`；`to_runtime_err`/`to_connection_err` 逐级挂 cause）、`command.rs`/`cmd_handler.rs` 通道载荷与生产端 | `mqtt-py tests.rs::runtime_err_carries_source_chain`（两级链 `__cause__` 断言）+ `test_a3_helpers.py::test_single_invalid_qos_error_cause_chain`（pytest：非法 qos → `RuntimeError` + `__cause__` 含 "protocol"） |

!!! note "历史验收记录与当时限制"

    `cargo test --workspace`、`cargo clippy --workspace --all-targets`（零警告）、
    `cargo check -p rs-mqtt-session -p rs-mqtt-proto --no-default-features`、`crates/mqtt-py/tests/` pytest（61 用例）。
     Windows 下运行 `cargo test -p rs-mqtt-py --lib` 前，需通过 `PYO3_PYTHON` 指定构建期解释器，
     并将其基础解释器目录加入 PATH，以便测试二进制加载 `python3xx.dll`；
    具体命令见[发布指南](../guides/releasing.md)；
    TLS 单向握手已实测（B3，`test_tls.py`）；mTLS（`--tls-client-ca` 侧要求 client 出示证书，`tls_set(ca, client.crt, client.key)` 实测往返）。

### 协议与传输集成回归

| 条目 | 实现 | 验证 |
|---|---|---|
| B1 共享订阅 broker wire 路径（此前**缺失**：router 支持 `SharedStrategy`/`shared_group`，但 broker SUBSCRIBE/UNSUBSCRIBE/会话恢复三处硬编码 `shared_group: None`，客户端 `$share/…` 订阅永不生效） | `broker/src/actor.rs` `split_shared_filter`（`$share/<group>/<filter>` → 解析后过滤器 + 组）+ SUBSCRIBE/UNSUBSCRIBE/`restore_subscriptions` 三处接线；`router/trie.rs` `client_filters` 还原原始 wire 串（`wire_filter`，会话持久化/去重口径正确） | `test_shared_sub.py`（2 用例：组内 4 条恰投 4 次且两组都分到 + 普通订阅对照全量各得）+ `trie` 单测 `client_filters_reconstructs_shared_wire_string` + 示例 `pub_sub_shared.py` 实跑 |
| B2 TLS 监听器韧性（一次**连接级**握手失败曾杀死整个 accept 循环——健康探测/端口扫描/误连即让 broker 进程存活但不再接受连接，客户端侧表现为连不上/命令阻塞） | `transport::Listener::accept_or_skip`（监听级 `Err` / 连接级 `Ok(None)` 分级）+ `broker::accept_loop_tls` 对 `Ok(None)` 跳过续听（TLS/WS/WSS 同源修复） | `test_tls.py::test_tls_roundtrip`（fixture 裸 TCP 健康探测不再杀监听器——修复前该测试必挂） |
| B3 TLS 真实握手门禁（补齐 A2「mTLS 实际握手未实测」）：broker rustls 服务端 + 客户端 CA 校验 + QoS1 往返；证书夹具 `tests/certs/`（CA + server + client，SAN 含 127.0.0.1，10 年测试专用） | `test_tls.py`（4 用例：正确 CA 往返投递 + 无 CA 零投递证明校验未被绕过 + mTLS 客户端出示证书往返 + 无 client cert 无投递） | 示例 `pub_sub_tls.py` 实跑 `TLS roundtrip OK` |
| B4 CA 材料 fail-secure（`ca_pem` 非空但 0 张可解析证书曾静默降级为空信任库） | `transport::build_client_tls_config` 拒绝 0 证书 `ca_pem`（`TlsConfig` 错误） | `transport/tests.rs` `ca_pem_must_contain_certificate` + `client_cert_material_invalid_rejected` |
| B5 保留消息 / 遗嘱 / v5 特性面（paho `pub_sub_retain` / `pub_sub_lwt` / `pub_sub_mqttv5` 范式） | 示例 `pub_sub_retain.py`（保留值 + 空载荷清除）/ `pub_sub_lwt.py`（子进程异常退出 → broker 代理发布 will）/ `pub_sub_mqttv5.py`（User Properties 往返 + v5 会话参数） | `test_retain.py`（2）/ `test_lwt.py`（1，`sys.executable` 子进程异常退出）/ `test_mqttv5_features.py`（2，v5 属性经 broker 路由保留） |
| B6 断线窗口语义钉死（引擎实为「命令等待重连，重连后送达；不自动恢复订阅（clean session）」——旧 docstring 误称「立即入离线队列返回 QueuedOffline」） | `engine.rs::publish` docstring 更正（三种状态：下线窗口等待 / 断连瞬间失败入离线队列 / 重连不自动 resubscribe） | `test_offline_queue.py`（2 用例：下线窗口 publish 经线程化不挂死且重连后完成 + resubscribe 后新发布投递） |
| B7 MQTT 3.1 Python 面：`parse_protocol_version("3")` / `("3.1")` → V31（legacy `MQIsdp`/3；paho `MQTTv31` 同义，别名对齐级别数字与点分名）、`("3.1.1")` / `("4")` → V311（3.1.1）、`("5")` / `("5.0")` → V5，类型级映射单测钉死 + pytest `test_mqtt31.py`（连接往返 + 非法别名拒绝） | `crates/mqtt-py-core/src/props.rs`、`.pyi` 文档、`crates/mqtt-py-core/src/tests.rs::protocol_version_parse`、`crates/mqtt-py/tests/test_mqtt31.py` | 示例 `examples/python/pub_sub_mqttv5.py`（附注已更新）+ Rust 示例 `crates/mqtt-client/examples/mqtt31.rs` 实跑 |
