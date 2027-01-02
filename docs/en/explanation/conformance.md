---
title: "Protocol Conformance"
description: "MQTT 3.1, 3.1.1, and 5.0 features mapped to implementation paths, regression tests, and historical coverage."
tags:
  - docs
status: new
---

## Protocol Conformance

> Each entry identifies an implementation path or regression test. Unsupported
> features and unverified environments are separate. Tests live in
> `crates/mqtt-{proto,codec,session,router,broker,client,transport}/` and broker
> integration tests. Historical counts and coverage do not describe a new run; the source
> commit and scope are in the [original release record](../history/releases.md).

### Frames and encoding

| Requirement | Test / implementation | Status |
| --- | --- | --- |
| Remaining Length ≤4 bytes; partial/illegal encodings rejected without panic | `malformed_remaining_length_no_panic`, `invalid_flags_rejected`, `packet_too_large_rejected` | Covered |
| PUBREL/SUBSCRIBE/UNSUBSCRIBE fixed-header low bits must be 0010 | `invalid_flags_rejected` | Covered |
| Required-zero flags and complete packet-body consumption in all three versions | `zero_required_flags_are_enforced`, `packet_bodies_must_be_completely_consumed_in_every_version` | Independent wire vectors |
| Malformed and protocol-error MQTT 5 frames receive DISCONNECT reason before close | `malformed_packet_receives_disconnect_before_close`, `codec_error_maps_to_v5_reason`, `protocol_violations_send_specific_disconnect_reasons` | Covered; structural failures map to 0x81 Malformed Packet, protocol-semantic violations to 0x82 Protocol Error, invalid Topic Alias to 0x94 Topic Alias invalid, and oversized frames to 0x95 |
| Second CONNECT and server-only packets from clients close the connection | `second_connect_and_server_only_packets_close_connection`, `inbound_packet_direction_is_enforced_for_both_roles` | Covered; session direction rules reject CONNECT/CONNACK/SUBACK/UNSUBACK/PINGRESP on a server and CONNECT/CONNACK/PINGREQ/SUBSCRIBE/UNSUBSCRIBE on a client; MQTT 5 sends DISCONNECT `ProtocolError` before closing, MQTT 3 closes |
| Session-level MQTT 5 closes send DISCONNECT reason | `topic_alias_unknown_empty_topic_closes`, `topic_alias_exceeds_max_closes`, `protocol_violations_send_specific_disconnect_reasons` | Covered; `CloseReason` maps to DISCONNECT `ProtocolError`, `TopicAliasInvalid`, `KeepAliveTimeout`, `ReceiveMaximumExceeded`, or `QuotaExceeded` before close |
| PUBLISH QoS=3 closes; QoS 0 forbids packet ID | `qos_bits` rejects from_bits=3; codec enforces IDs | Covered |
| Two-byte string length, strict UTF-8, binary exemption | `topic_name_rejects_wildcards`, `properties_duplicate_rejected`, `validate.rs` | Covered |
| Independent receive and complete outbound Maximum Packet Size enforcement | `packet_too_large_rejected`, `writer_allows_exact_fit_and_rejects_one_byte_over_atomically`, `outbound_default_does_not_inherit_receive_limit` | Inbound and outbound covered |

Packet-size boundary and lifecycle coverage:

- Proto wire-length tests and codec `packet_size.rs` compare UTF-8/property lengths
  and Remaining Length transitions, exact fits and unchanged output on rejection.
- Session `tests/packet_size.rs` and client `engine/tests/packet_size.rs` cover
  admission before ID/quota/alias changes; reconnect tests retain accepted FIFO
  publications under smaller limits while allowing independent PUBREL completion.
- Broker `actor/tests/packet_size/` covers live and retained recipient isolation,
  offline and restored exchange cleanup, injected store failures, fitting controls,
  receive violations and an unsendable CONNACK before takeover. Its redb restart
  regression verifies durable discards and subsequent fitting-message completion.
  Shared-subscription routing keeps the existing selection policy.
- Broker queue-admission tests constrain byte capacity and DropOld queues, checking
  that connected-recipient size discards precede disconnects and eviction. Codec
  and client shutdown regressions verify normal DISCONNECT at a two-byte peer limit.
- The broker configurable receive limit (`BrokerConfig.max_packet_size`) is covered by
  configuration validation tests and `actor/tests/packet_size/negotiation.rs`:
  default/custom MQTT 5 CONNACK advertisement, initial CONNECT and post-handshake
  enforcement, exact-fit acceptance, and MQTT 3/5 oversize closure.
- Broker `sys_topic/tests.rs` verifies that oversized `$SYS` updates do not consume
  a queue slot needed by a fitting update, isolates recipients, and includes
  Subscription Identifiers when checking exact-fit frames.

### Topics

| Requirement | Test | Status |
| --- | --- | --- |
| No publish wildcards; legal `#`/`+` positions | `topic_name_rejects_wildcards`, `topic_filter_hash_position` | Covered |
| `a/#` matches `a` | `topic_filter_matches_hash_parent`, `hash_matches_parent_itself_and_deep` | Covered |
| `+` matches one level including empty | `plus_matches_single_layer_including_empty`, `topic_filter_plus_matches_single_layer` | Covered |
| Leading wildcard excludes `$` topics | `system_topic_immune_to_leading_wildcards`, `topic_filter_system_isolation` | Covered |
| Empty topic invalid | `topic_filter_hash_position` | Covered |

### QoS

| Requirement | Test / implementation | Status |
| --- | --- | --- |
| QoS 1/2 replay on session reconnect; no online timer resend (MQTT 5 §4.4) | `online_ticks_never_retransmit_exchanges_but_reconnect_does` | Covered |
| QoS 2 four-step handshake, idempotent receiver | `qos2_full_handshake_idempotent`, `qos2_outbound_two_phase`, `publish_roundtrip_all_qos` | Covered |
| Unknown PUBREL still returns PUBCOMP | `unknown_pubrel_still_pubcomp` | Covered |
| Unknown PUBREC releases with PUBREL; unknown PUBREL completes with PUBCOMP | `unknown_pubrec_releases_with_packet_id_not_found`, `unknown_pubrec_pubcomp_counted` | Covered; MQTT 5 responds with Packet Identifier not found (0x92); MQTT 3 omits the reason code |
| Delivery QoS=min(publish,subscribe) | `qos_bits`, `QoS::min`, `send_quota_backpressure_queues` | Covered |
| QoS 0 immediate delivery without inflight | `qos0_immediate_deliver_no_inflight` | Covered |
| QoS 1 persistence before PUBACK | `qos1_inbound_persist_deliver_puback` | Covered |

### Retained messages and Will

| Requirement | Test / implementation | Status |
| --- | --- | --- |
| Empty payload and retain=1 deletes retained value | `empty_retain_payload_deletes_retained` | Covered |
| New subscription delivers retained value; Retain Handling 0/1/2 | `retained_message_delivered_on_new_subscribe`, `retain_handling_1_only_on_new_subscription`: persistent-session first RH=1 subscription delivers, reconnect/resubscribe does not (ADR-0017) | Covered |
| CONNECT carries/activates Will | `connect_with_will_roundtrip_v5`, `connect_returns_connack_success` | Covered |
| Will Delay comes from Will Properties and is capped by Session Expiry. DISCONNECT 0x04 requests Will publication. | `actor::tests::will_lifecycle`, CLI `persistence::will` | Includes redb recovery after forced process termination |
| v3 live delivery retain=0 | `retained_message_delivered_on_new_subscribe` | Covered |

#### Delayed Wills after restart

After disconnection, redb stores the pending Will, publisher identity and absolute deadline.
Downtime counts toward the delay. All listeners share one recovery pass after subscription restoration.
The broker processes overdue Wills before accepting connections and waits only the remaining time for others.
Resuming the same session before the deadline cancels the Will. Clean Start triggers the old Will immediately.
Publication checks the current ACL using the original identity. A denial discards the Will.

At startup and during delayed publication, the built-in redb backend commits the retained update,
eligible persistent queues, notification outbox and Will deletion in one transaction.
Routes carry the session generation; the transaction checks generation, principal and expiry.
Durable wakeups merge per session and are confirmed only against the matching version and an empty queue.
Each recipient has a queue limit and shares the global outbox budget. Refusal leaves its previous queue intact.
Replacing any store handle disables this joint commit. Custom `MessageStore` implementations inherit
per-recipient writes unless they override `enqueue_recovered`.

Recovery covers committed schedules only. A crash while the publisher is still connected or before commit
can lose the Will. Live notifications are bound to the original connection and broker boot, claimed by
committed deletion, and attempted once through the bounded channel. A crash after claim can lose them.
With custom stores, a crash between fanout and deletion can cause redelivery.
Memory storage is process-local. Custom `SessionStore` backends need `save_will`, `list_wills`
and `delete_will` for durable recovery.

### Sessions and keepalive

| Requirement | Test / implementation | Status |
| --- | --- | --- |
| Takeover closes old connection (v5 0x8E / v3 close) | `session_takeover_closes_old_connection` | Covered |
| Empty client_id semantics and server-assigned IDs (§3.1.3.1) | `anonymous_clients_get_unique_ids`, `invalid_connect_client_ids_receive_connack_before_close`, `connect_validate_client_id_paths` | Covered; MQTT 3.1 rejects empty IDs, MQTT 3.1.1 rejects empty IDs without Clean Session with CONNACK `ClientIdNotValid`, and MQTT 5 assigns an Assigned Client Identifier |
| Client adopts Assigned Client Identifier for reconnects; malformed assignment is rejected | `reconnect_uses_assigned_client_identifier`, `assigned_identifier_must_match_empty_request_and_be_nonempty` | Covered; an empty-id MQTT 5 connection reconnects with the server-assigned value; assignments for non-empty requested IDs and empty assigned values are `ProtocolViolation` |
| Client persists and reuses Assigned Client Identifier across restarts | `persisted_assigned_client_identifier_is_reused_after_restart`, `clean_start_clears_persisted_assigned_client_identifier`, `assigned_client_id_round_trips_and_rolls_back_on_save_failure`, `legacy_v2_store_loads_without_assigned_id_and_migrates` | Covered; empty-id MQTT 5 connections persist the assigned identifier for reconnects and `clean_start=false` restarts, `clean_start=true` clears it, failed checkpoints roll back, and earlier stores migrate without an assigned identifier |
| Unsupported CONNECT protocol levels return CONNACK before close | `unsupported_connect_protocol_level_receives_connack_before_close` | Covered; recognized names (`MQTT`/`MQIsdp`) get the pre-v5 CONNACK `UnsupportedProtocolVersion` (return code 0x01), matching Mosquitto; unknown names close without CONNACK |
| MQTT 3 CONNECT Password Flag requires User Name Flag; MQTT 5 allows password-only credentials | `password_without_username_is_rejected_only_before_mqtt5`, `password_without_username_is_rejected_before_mqtt5` | Covered; MQTT 3 closes without CONNACK; MQTT 5 succeeds |
| Client rejects Session Present=1 after Clean Start | `session_present_with_clean_start_is_protocol_violation` | Covered; MQTT 3.1.1 and MQTT 5 client handshakes fail with `ProtocolViolation` |
| Server keepalive timeout at 1.5× interval | `server_keepalive_150x_timeout_closes` | Covered |
| CONNECT starts the server clock; subscription traffic refreshes it; client uses outbound activity and an independent PINGRESP deadline | `silent_connection_expires_without_any_post_connect_packet`, `subscription_traffic_refreshes_the_server_keep_alive_clock`, `engine::tests::heartbeat`, `session::tests::timers` | Covered; missing PINGRESP closes after one Keep Alive interval |
| All Clean Start / Session Expiry combinations | `check_session_expiry_combo`; `clean_start_and_session_expiry_matrix_matches_registry_state`, `clean_start_and_session_expiry_matrix_matches_redb_state` cover clean_start true/false × expiry absent/0/60/`u32::MAX` | Covered; redb restart retention has separate regression |

### MQTT 5.0

| Requirement | Test / implementation | Status |
| --- | --- | --- |
| Packet/Will property allowed sets, duplicate and value rejection | `connack_accepts_response_information_and_capability_properties`, `subscription_identifier_is_subscribe_only_and_single_nonzero`, `every_boolean_property_rejects_two_before_conversion`, `will_properties_have_their_own_allowed_set` | Independent vectors for these cases; not a claim of complete protocol certification |
| Packet-specific Reason Code sets; unknown raw values rejected | `reason_tables_accept_only_the_standard_wire_values` (all 256 values), `disconnect_with_will_keeps_its_wire_reason` | Independent wire vectors |
| Bidirectional Receive Maximum | `send_quota_backpressure_queues`, `v5_connack_receive_maximum_and_props_roundtrip`, `receive_window_drains_queued_delivery_immediately` | Covered |
| Client honors CONNACK Maximum QoS and retain/wildcard/shared/subscription-identifier availability; defaults and reconnect replacement | `mqtt-client/src/engine/tests/capabilities/`; Python `test_server_capabilities.py` checks both facades and languages, local refusal without wire traffic, and supported identifier encoding | Covered; Maximum QoS does not restrict subscription QoS; UNSUBSCRIBE remains available |
| Reconnect capability reduction preserves accepted publication state without sending an incompatible PUBLISH | `mqtt-session/src/session/tests/capabilities.rs`, client `capabilities/recovery.rs`: bounded queues, order, IDs, later compatible replay and PUBREL progress | Covered; an incompatible queue head waits and continues consuming capacity |
| One member per (ShareName, full filter), round-robin/sticky | `shared_identity_includes_the_full_filter`; trie removal tests prevent allocation on missing unsubscribe and prune empty branches | Covered |
| Shared subscription creation skips retained delivery | `shared_subscription_skips_retained_delivery_and_receives_live`, `persistent_shared_subscription_is_snapshotted_for_reconnect` | Covered; live routing and persistent snapshot remain intact |
| No Local subscription flag | `no_local_flag_carried_in_result` | Covered |
| Invalid subscription options are Protocol Errors | `protocol_violations_send_specific_disconnect_reasons` | Covered; No Local on shared filters, QoS 3, Retain Handling 3, zero and duplicate Subscription Identifier reject with DISCONNECT 0x82; reserved option bits remain Malformed Packet 0x81 |
| Reconnect inflight replay DUP=1 | `reconnect_replays_inflight_dup1`, `offline_queue_respects_bound`, `backoff_grows_and_caps` | Covered |
| Bidirectional Topic Alias: zero, cap, unknown aliases | `topic_alias_within_max_delivers`, `topic_alias_exceeds_local_max_closes`, `alias_maps_reset_on_reconnect` (session maps, A27). Broker `connack_broadcasts_topic_alias_maximum`, `topic_alias_resolved_on_publish`, `topic_alias_unknown_empty_topic_closes` (0x82), `topic_alias_exceeds_max_closes` (0x94), `protocol_violations_send_specific_disconnect_reasons` (zero -> 0x94). Client `client_engine_v5_connect_carries_capability_properties` sends TopicAliasMaximum/ReceiveMaximum/MaximumPacketSize/SessionExpiryInterval | Covered end to end, ADR-0017; alias zero and above-max close with Topic Alias invalid 0x94, unknown empty-topic alias closes with Protocol Error 0x82, and ACL authorization for alias-only PUBLISH runs after alias resolution |
| Message Expiry includes queue time | `replay_offline` checks `om.expiry`; retained `expiry_from_props`; `queued_live_delivery_carries_and_decrements_message_expiry`, `remaining_expiry_rounds_partial_seconds_up`, `zero_message_expiry_expires_retained_and_offline_immediately`, `zero_expiry_retained_publish_deletes_without_consuming_quota`, `zero_expiry_retained_publish_deletes_existing_without_quota_rejection`, `zero_expiry_message_does_not_evict_queued_offline_delivery`, `zero_expiry_publish_does_not_evict_redb_offline_queue`; background `sweep_once`, `purge_expired_offline`, `purge_expired_retained`, `message_expiry_background_purge`; redb reopen `reopened_session_and_retained_expiry_remain_expired`, `reopened_offline_expiry_counts_downtime_and_preserves_live_deadline` | Covered, ADR-0012; value 0 expires immediately and online queued deliveries carry/decrement the deadline; partial-second remaining intervals round up while the deadline is still in the future so immediate delivery never reports expiry 0; zero-expiry published messages are dropped before retained/offline admission, delete retained values without consuming quota, and cannot evict queued deliveries; redb persists wall-clock deadlines so downtime counts across reopen |
| UNSUBACK per-filter removal status | `unsubscribe_reports_removed_and_missing_filters_per_entry`, `no_op_unsubscribe_reports_missing_without_snapshot_commit`, `unsubscribe_repairs_snapshot_filtered_by_acl_restore` | MQTT 5 returns `Success` for removed filters and `NoSubscriptionExisted` for absent ones; stale snapshots are reconciled while matching subscription sets skip commits; MQTT 3 wire shape unchanged |
| Multiple Subscription Identifiers on overlapping filters | `from_publish` injects `Recipient.sub_ids`, `Trie::client_filters` aggregates (A27) | Covered |
| Server-assigned Subscription Identifiers replace stale delivery values | `from_publish_replaces_preexisting_subscription_identifiers`, `from_retained_replaces_preexisting_subscription_identifiers` | Covered; persisted legacy retained/outbound copies cannot forward spoofed identifiers |
| Retain As Published on live messages | `from_publish` uses `retain_as_published`; v3 always 0 (A27) | Covered |
| Overlapping subscriptions with conflicting No Local/RAP | `conflicting_delivery_options_split_recipients`, `overlapping_no_local_delivers_when_another_subscription_allows_it`, `overlapping_retain_as_published_preserves_both_flags` | Covered; conflicting flags split deliveries instead of inheriting another subscription's options |
| Client PUBLISH/Will on broker-owned `$SYS` topics | `reserved_sys_publish_rejected_without_delivery_or_retention`, `reserved_sys_publish_v3_acknowledges_without_delivery`, `reserved_sys_will_is_not_published` | Covered; MQTT 5 returns PUBACK/PUBREC `NotAuthorized`, MQTT 3 acknowledges without delivery, and rejected messages are not routed, queued, or retained |
| ACL-denied PUBLISH acknowledgement | `deny_all_acl_denies_publish`, `deny_all_acl_denies_v3_publish_without_disconnect`, `injected_listener_auth_resolves_groups_and_enforces_group_acl` | Covered; MQTT 5 returns PUBACK/PUBREC `NotAuthorized` without disconnecting, MQTT 3 completes acknowledgement without delivery |
| Request/Response property forwarding | `publish_roundtrip_prop`, ResponseTopic/CorrelationData pass through Properties (A27) | Covered |
| AUTH wire representation | `auth_data_uses_the_authentication_data_property_without_a_payload`; codec accepts only 0x00/0x18/0x19 | Authentication Data is a property, not a payload; role/order checks belong to the connection actor |
| Initial enhanced authentication (§3.15 / §4.12) | `mqtt-broker/tests/integration/enhanced_auth/` and `mqtt-client/src/engine/tests/authentication/` cover zero/multi-round data, final proof, method/reason/order rejection before callbacks, fixed deadlines, cancellation, concurrent exchanges, reconnect and complete AUTH/CONNACK sizes against the client limit before takeover | Local TCP and Rust broker/client round trips covered. Failed authentication preserves old connections, Sessions and pending client publications. `interop_auth` passed with Mosquitto 2.0.18 `mirror`. Python clients configure callbacks with `set_enhanced_auth`. |
| Established-connection reauthentication (§3.15 / §4.12) | `mqtt-broker/tests/integration/authentication/`: successful CONNACK confirms the CONNECT method and omits it when absent; original method required every AUTH round; client Success, stray Continue and overlapping starts rejected before callbacks; multi-round success, rejection, ordinary packet flow and reconnect reset | Local TCP only. Rust and Python clients initiate with `reauthenticate`; `auth_challenge` returns challenge or final data in `AuthReply`. Protocol errors send DISCONNECT 0x82, policy rejection sends 0x87. |
| Reject disallowed packet properties (§3.1.5) | `disallowed_property_on_publish_rejected`: SessionExpiryInterval on PUBLISH → `PropertyNotAllowed`; `validate_packet_properties` has 12 OASIS allowed sets (A27) | Covered |
| Response Topic property rejects wildcard characters | `property_value_ranges_are_validated`, `response_topic_wildcards_rejected_on_decode` | Covered; `+` and `#` rejected as protocol errors (0x82) |
| Client validates outgoing PUBLISH properties | `invalid_publish_properties_never_reach_peer` | Covered; server-only Subscription Identifier, disallowed IDs/values and wildcard Response Topics fail locally before wire |
| Client validates outgoing Will properties | `invalid_will_properties_fail_before_network` | Covered; invalid Will property IDs/values fail locally before network access |
| Client PUBLISH containing server-only Subscription Identifier | `client_publish_with_subscription_identifier_is_protocol_error` | Covered; MQTT 5 DISCONNECT 0x82, connection closed, no routing or retention |
| Reject Payload Format Indicator >1 | `payload_format_indicator_gt_1_rejected` | Covered; values greater than 1 are rejected as Protocol Error (0x82) |

### Backpressure and offline behavior

| Requirement | Test / implementation | Status |
| --- | --- | --- |
| Overflow does not block fanout (`try_send`) | `deliver_online` applies `OverflowPolicy` and counts rejected deliveries | Covered |
| Slow consumer default Disconnect | On queue quota exhaustion, MQTT 5 attempts DISCONNECT `0x97` (Quota exceeded). MQTT 3.1.1 closes the connection (ADR-0007). | Covered |
| Persistent-session offline replay | `offline_queue_replayed_on_reconnect` (A26) | Covered |
| Offline byte cap | `offline_queue_byte_cap_enforced`, 50B cap / two enqueues (§7/A2) | Covered |
| Offline DropOld removes oldest | `offline_dropold_keeps_newest`, VecDeque `pop_front` (ADR-0007/0011) | Covered |
| Online DropOld removes oldest | `routing_evicts_oldest_online_delivery_under_drop_old`, `registry::delivery_queue` entry/byte eviction tests | Covered |
| Abnormal close publishes Will; normal close suppresses | `will_published_on_abnormal_close` (A25) | Covered |
| `max_subscriptions` enforcement | `subscription_cap_denies_new_filter`: cap=2 rejects third new filter with SUBACK `UnspecifiedError`, same-filter renewal allowed (§7/A2) | Covered |
| `max_clients` enforcement | `max_clients_rejects_new_connection`: cap=1 rejects second with CONNACK `ServerUnavailable` + EOF (§7/A2) | Covered |

#### Historical implementation corrections

**SUBACK/UNSUBACK validation:** delegates to proto
`ReasonCode::validate_for(Suback/Unsuback)` plus a raw-code round-trip guard.
The former codec set `{0,1,2,0x80}` could not decode `NotAuthorized` (0x87) from
ACL rejection. Tests: `connect_rejected_by_authenticator_closes_v5`,
`deny_all_acl_denies_subscribe`. Encoding a QoS>0 PUBLISH without a packet ID returns
`CodecError::Malformed`; tests `publish_qos_gt0_without_packet_id_rejected` and
`publish_qos0_with_packet_id_still_encodes`. Subscription and client caps were previously
validated only as positive; the actor now enforces them on subscribe and registration.

**Enhanced authentication, DropOld, and WS listeners:** custom authenticators cover
Continue/Reject and the AUTH codec/proto fixes above. Offline DropOld uses real `VecDeque`
eviction; online delivery queues use policy-aware oldest-entry eviction without
degrading to drop-new. WS/WSS
`Listener`, `accept_ws_mqtt`, and generic `WsByteStream` are wired into the CLI broker
(`ws_listen_serves`, `ws_broker_roundtrip`, ADR-0010). Cross-broker interop,
reference-hardware SLOs, cross-platform wheels, and local `llvm-cov`/`cargo-deny`/`fuzz`/24h-soak
runs remained unverified or CI-wired only. Real redb crash injection/SLO throughput remained
unverified. Wall-clock deadlines on disk restore session, offline, and retained expiry
across reopen with downtime counted (`reopened_session_and_retained_expiry_remain_expired`,
`reopened_offline_expiry_counts_downtime_and_preserves_live_deadline`); host clock changes
affect reconstructed deadlines.

**redb persistence and expiry purge (ADR-0012):** optional `RedbSessionStore`, `RedbMessageStore`, and
`RedbRetainedStore` persist sessions, outbound inflight state, inbound state, and retained
messages according to `BrokerConfig.store_backend`. `persist` writes inbound records through
`put_inbound` instead of only counting them, verified by `redb_stores_survive_restart`; the
memory default is unchanged. `sweep_once` purges expired offline and retained messages;
offline `VecDeque` cleanup checks `OfflineMsg.expiry`, recomputes `offline_bytes`, and
`enqueue_offline` captures `expiry_from_props` (`message_expiry_background_purge`).

### Test layers

The current workspace gate runs all features with locked dependencies. Named
security regressions must execute passing tests; an empty match fails the gate.
Dependency policy checks include sources as well as licenses and advisories.
The PowerShell probes `check-workers.ps1`, `check-workers-default.ps1` and
`bench-regress.ps1` print observations for manual diagnosis; their exit codes
do not establish worker-count or throughput acceptance.

> **Current CI review (2026-12-06):** in addition to default-feature workspace
> tests, `cargo test -p rs-mqtt-broker --features redb-store --locked` now exercises
> the optional persistence regressions. Short fuzz runs are part of the normal
> gate. The unreachable `nightly-fuzz` / `soak` jobs have been removed. Continuous
> local runs now use `scripts/longrun.py` on Linux, including Ubuntu WSL, with
> fixed binaries, source hashes, logs and resource samples. A run counts as 24h
> validation only after its result records a completed 86400-second stage.

| Layer | Test / configuration | Historical status |
| --- | --- | --- |
| Unit proto/codec/session/router | Crate `#[cfg(test)]`; early record 88 green, not current total | Covered |
| Property tests | proptest codec `roundtrip_*`, v3/v5 packets | Covered |
| Fuzz smoke | `fuzz/fuzz_targets/codec_decode`; nightly toolchain, default ASan, failures fail the gate | Local 60-second smoke passed; continuous 24h result tracked separately |
| In-process broker + real TCP | `tests/integration.rs`: connack/pub-sub/retained/qos1/qos2/will/offline/takeover/v5-props | Covered |
| Chaos reconnect | `chaos_reconnect_no_session_loss` | Covered |
| Chaos disorder/duplicates | `chaos_duplicate_reordered_acks`: dup PUBLISH, unknown PUBREL/PUBCOMP do not panic | Covered |
| Chaos slow consumer | `chaos_slow_consumer_overflow`: outbound_queue=2 / DropNew, flood does not block | Covered |
| Chaos takeover | `chaos_takeover_contention`: four same-ID connections, newest survives | Covered |
| Chaos QoS 2 | `chaos_qos2_exactly_once`: duplicate QoS 2 PUBLISH, one subscriber delivery | Covered |
| 24h RSS<5% / fd=0 | `scripts/longrun.py`: compare RSS medians after warmup and measurement, require unchanged active fd count and drain to idle baseline | Requires a completed local result; reference-hardware SLOs remain unverified |
| Local bounded-state soak | `crates/mqtt-broker/examples/soak.rs`: Router+Session, 100k messages ×400 mixed literal/+/#/shared QoS 1 subscribers, distinct filters 508→508, inflight 0≤32; release takes seconds | Historical local PASS; no state growth/deadlock in this test |

#### Continuous local fuzz and soak

Run from the repository root on Linux. Every mode needs stable Rust/Cargo; the
commands below use `uv` to run the script. `both` and `fuzz` also need nightly,
cargo-fuzz, a C++11 compiler, and sanitizer support. `soak` builds only the CLI
and does not need the fuzz toolchain.

| Mode | Stages | Command | Toolchain |
| --- | --- | --- | --- |
| `both` | Fuzz, then soak; each runs for `--duration` seconds (86400 by default) | `uv run --no-project python scripts/longrun.py --mode both` | Stable + nightly Rust, cargo-fuzz, C++11 compiler, sanitizer |
| `fuzz` | Fuzz only, for `--duration` seconds | `uv run --no-project python scripts/longrun.py --mode fuzz` | Stable + nightly Rust, cargo-fuzz, C++11 compiler, sanitizer |
| `soak` | Warm up, then measure soak for 86400 seconds by default | `uv run --no-project python scripts/longrun.py --mode soak` | Stable Rust; no nightly or cargo-fuzz |

In `both` mode the two stages run sequentially for 86400 seconds each by default. Soak establishes 1000
publishers and one subscriber at a requested 10000 messages/s, warms up for 60
seconds, then measures for 24h. This is local stability evidence; it does not
establish reference-hardware throughput, delivery-rate or P99 SLOs.

The benchmark subscriber waits for the initial Connected event and successful
SUBACK before reporting readiness. After a clean-session reconnect it subscribes
to `bench/+` again and waits for SUBACK; reconnections do not increase the startup
subscriber count. The real-broker regression
`subscriber_restores_subscription_after_server_disconnect` verifies resumed delivery.
This recovery does not guarantee lossless QoS 0 delivery, and the 30-second
publication/delivery stall gate still applies.

The soak driver keeps connection lifecycle logging enabled and redirects it to
the workload log files, so a disconnect and reconnect can be investigated after
a failure. `delivery_audit` records the final `published × fanout − delivered` gap, subscriber reconnect count
and slow-consumer disconnect requests; the gap is retained as audit data and is not required to be zero.
`uninterrupted` is true only when each subscriber has one connect followed by one disconnect, with no reconnects
or slow-consumer disconnect requests.
The soak driver sets `RUST_LOG=info,mqtt_broker::registry::connection=debug` for the broker process.
`subscriber_slow_disconnect_requests` counts logged requests independently of observed reconnects.
After the workload drains, `delivery.json` retains the full traffic report, audit and drained resource sample
even when the bench, drain, RSS, active-fd or continuity check fails. `uninterrupted=false` fails the soak;
use `result.json` for the run status and error. The gate derives continuity from broker log events:
a mid-run disconnect that leaves no log event and no reconnect is not observable today (the bench
subscriber task errors on connection loss, so the run still fails at the bench exit check);
re-derive the gate if the bench gains auto-reconnect or a tolerance mode.

Forced termination may leave `result.json` at `preparing` or `running`. Inspect it without
changing the evidence using `python3 scripts/longrun_status.py <output-directory>` on Linux.
New runs record the boot ID and process start ticks to distinguish the original process from
a reused PID. Older evidence can use the matching driver entry in `start-audit.json`.
`orphaned` means that the original process has exited without a terminal record; `unknown`
means its identity cannot be verified, including inspection after a different boot.
The inspector returns zero only for a recorded `passed` result; this is not an archive,
artifact hash, workload cleanup or release acceptance check.
When the broker requests a slow consumer disconnect, `broker.log` records the client ID, refusal reason,
reason code, queue depth and capacity. Compare `unix_ms / 1000` with `time` in `metrics.jsonl`.
Queue depth can change between the refusal and the log entry.
Non-terminal runs produce no animated progress output.

The printed `target/longrun/<UTC timestamp>/` directory retains fixed binaries,
SHA-256 manifests, build and workload logs, fuzz corpus/crashes, `metrics.jsonl`
and `result.json`. A nonzero exit, early exit, invalid traffic report, RSS growth
of at least 5%, changed active fd count or failure to drain fails the run.
`preparing` and `running` are progress states; only `passed` records completion.
Keep the machine and WSL running for the full sequence. Shorter durations and
smaller connection counts check the driver but do not replace a 24h run.

### Client acknowledgment and connection regressions (2026-12-09)

| Contract | Implementation | Regression coverage |
| --- | --- | --- |
| Unsubscribe completes on its matching successful UNSUBACK, with a ten-second acknowledgment wait limit | Client engine pending controls distinguish SUBACK from UNSUBACK; MQTT 3 accepts no reason entries, MQTT 5 accepts Success or No Subscription Existed; rejection, incorrect reason count, write failure, timeout and disconnect return errors | `mqtt-client/src/engine/tests/subscriptions/unsubscriptions.rs`; Python `test_unsuback.py` covers both clients, protocol aliases, delayed confirmation, rejection and concurrent message consumption |
| Receive packet size and heartbeat follow configured and negotiated values | Receive codec uses `ClientConfig.max_packet_size` in all versions; MQTT 5 Server Keep Alive overrides the requested interval, including zero | `mqtt-client/src/engine/tests/negotiation.rs` |
| Outbound limits reject new requests and defer accepted replay | CONNACK configures writer and Session independently of the receive codec; absent means `u32::MAX`, zero is invalid | Client packet-size and publishing reconnect tests; Session packet-size tests |
| Topic Alias limits and mappings belong to one direction of one connection | CONNECT and CONNACK limits are independent; alias zero and above-max use Topic Alias invalid (0x94), unknown empty-topic aliases use Protocol Error (0x82); inbound aliases are resolved and removed before delivery or storage; reconnect clears both maps | `mqtt-session/src/session/tests/aliases.rs`, `mqtt-broker/tests/integration/aliases.rs`, client negotiation tests |
| Inbound malformed/protocol errors send MQTT 5 DISCONNECT reason before close | `malformed_inbound_frame_sends_disconnect_malformed_packet`, `session_protocol_error_sends_disconnect_protocol_error`, `topic_alias_invalid_sends_disconnect_topic_alias_invalid`, `inbound_oversize_sends_disconnect_only_when_the_peer_limit_permits_it` | Covered; codec `v5_reason` and session `CloseReason` map to DISCONNECT 0x81/0x82/0x94/0x95; oversized close packets remain suppressed when the peer Maximum Packet Size cannot fit them |
| Persisted subscription restore honors current CONNACK capabilities | `capabilities_omitted_on_reconnect_restore_defaults`, `restore_skips_subscriptions_unsupported_by_current_capabilities` | Covered; shared, wildcard and Subscription Identifier features disabled by CONNACK stay local and restore on a later compatible connection |
| WS/WSS carry MQTT binary data with the `mqtt` subprotocol | Server accepts `mqtt` in comma lists and repeated headers, rejects absence with HTTP 400; client rejects missing selection; byte stream rejects text and completes empty-buffer reads immediately | Transport WebSocket/stream tests; `mqtt-broker/tests/integration/websocket.rs` runs local WS and certificate-verified WSS, all three protocol versions, QoS 0/1/2, subscribe and unsubscribe |

These are local regression checks. Public-broker TCP/TLS/WS/WSS results are
recorded in [interop](interop.md) (72/72 on 2026-12-14). Full enhanced
authentication (application-supplied algorithm, no CLI callback or reauthentication command) and
long-running production SLO validation remain subject to the limits described above.

### Historical coverage

Coverage measures lib-target logic, excluding test-only `src/**/tests.rs`, per
the sibling-test-module convention. The figures below are retained history.

| Crate | Historical line coverage | Target | Historical interpretation |
| --- | --- | --- | --- |
| mqtt-proto | 85.94% | ≥90% | Logic files: packet 100%, properties 91.5%, qos 95.7%, reason 100%, topic 89.1%; lib includes crate seams, test-only files excluded; reevaluate on current metric |
| mqtt-session | 96.14% | ≥90% | Quota close, unknown ACK, PINGREQ, bidirectional aliases, keepalive |
| mqtt-router | 96.65% | ≥90% | client_filters/collect, non-# unsubscribe, plus pruning, QoS aggregation, shared selection |
| mqtt-codec | 97.96% | ≥90% | 15 packets ×v3/v5, errors, version fidelity, panic-free fuzz, public APIs |

Historical additions: proto +8 test modules; codec +55 (`mod coverage`, version
fidelity, panic-free fuzz, public surface); session +3. Fixed codec `take_u8`
not advancing. Another historical codec record is **83.99% →97.95%** after
`error.rs::v5_reason` and lib version/Encoder/Decoder/frame_len/decode_bytes,
SUBSCRIBE reserved bits, CONNACK flags, SUBACK/UNSUBACK codes, randomized and
all-truncated-prefix panic-free checks. Windows
`cargo llvm-cov -p rs-mqtt-codec` recorded 97.95% lines / 100% functions. These
distinct recorded values are preserved, not reconciled into a new result.

### CLI contracts

| Contract | Implementation | Evidence / check |
| --- | --- | --- |
| broker/pub/sub/bench/config/auth-hash families (plus completions) | `crates/mqtt-cli/src/{broker,publisher,sub,bench,config,auth_hash}.rs` | Workspace CLI unit/integration tests |
| Globals URI/profile/quiet/verbosity | `main.rs` Cli | Help audit |
| Language selection | `--lang` / `MQTT_LANG` / locale / platform / English | [Selection contract](../api/localization.md); current runtime gate is separate from this historical table |
| stdout data, stderr logs/status, quiet metadata suppression | clap + tracing stderr | Historical sub pipe hexdump without ANSI |
| Stream-specific TTY color; NO_COLOR/TERM=dumb override always | `style.rs` console, global `--color` | `auto_mode_disabled_by_env_signal`, `env_signal_wins_over_always`; forced pipeline ANSI / default plain text |
| raw/json/hex/base64 and topic/qos/retain metadata | `format.rs`, `sub.rs::meta` | CLI integration |
| Exit 0/1/2/3/4, including custom connect=3/protocol=4 | `exit.rs`, `CliError::exit_code` | `exit_code_mapping`, `--qos 9`→2, unreachable→3, success→0 |
| No args gives concise help/examples on stderr, exit 2 | `arg_required_else_help` | `no_arg_shows_concise_help_with_examples` |
| Non-TTY progress silent | `indicatif`, `stderr_is_tty`, hidden draw target; quiet/env gating | `bench_no_color_disables_progress_animation`, no CR/ANSI |
| B8 multi-process bench and random workload | `BenchArgs/run_multi/parse_u64_line/PublisherCfg`; all child statuses checked; invariant merged stdout; fanout separate from subscribers, default fanout=subscribers; Xorshift random topic/payload | `tests/bench_gate.rs`: single report fields, merged `processes: 2`/`published_total:`, `(random)` |
| Interactive missing pub payload | `dialoguer::Input` on stderr, only TTY/nonquiet | Source audit; noninteractive `missing_required_arg_exits_2` does not block |
| miette application diagnostics, thiserror library errors | `error.rs` Diagnostic, `exit.rs/main.rs` Report/hook/ExitCode | `connect_failure_exits_3_with_hint` checks diagram/error/hint on stderr |
| BrokenPipe does not panic | `output::emit_line`, sub/bench | Source check: closed sub pipe breaks and exits 0 |
| Broker HTTP/HTTPS operations endpoints (`ops_listen`, `--ops-listen`, token/TLS, `/api/v1` management) | `mqtt_broker::ops`, broker CLI | `crates/mqtt-broker/tests/ops_http.rs`, `crates/mqtt-cli/tests/ops.rs`: health/readiness, Prometheus labels and `$SYS` samples, HEAD/404/405/400, oversized/malformed isolation, bind/token/TLS failure ordering, bearer protection, HTTPS, client/session/retained management, and live publish metrics |
| Native OTLP/HTTP export (`[otlp]`) | `mqtt_broker::otlp`, broker CLI | `crates/mqtt-broker/src/otlp/tests.rs`, `crates/mqtt-cli/tests/observability.rs`, `scripts/operations_smoke.py`: protobuf metrics/logs/traces, headers/redaction, failure isolation, startup validation |
| Auth/ACL groups, injected external authenticators, dependency-file hot reload | `crates/mqtt-broker/src/{auth,auth_file,acl_file,broker_shared/security}.rs`, CLI reload loop | `crates/mqtt-broker/src/acl_file/tests.rs`, `auth_file/tests.rs`, `broker_shared/tests.rs`, `tests/integration/security.rs`, `crates/mqtt-cli/tests/reload.rs`, `examples/external_auth.rs` |
| Human recovery hints for connect failure | `exit.rs::report_client` | Same connect failure integration test |
| bash/zsh/fish/powershell completion stdout only | `completions.rs`, clap_complete | `completion_scripts_stdout_only`, four shells |
| CLI acceptance suite | `tests/cli.rs`, spawned binary/broker | Historical 7/7 via `cargo test -p rs-mqtt-cli --test cli` |
| Release distribution | Root `[profile.release]`, strip/lto | Historical release build |

### Client auth, Will, and stubs

| Item | Implementation | Historical validation |
| --- | --- | --- |
| E1 `ClientConfig.will: Option<LastWill>` and `set_will` | `config.rs`, CONNECT uses `cfg.will.clone()` in `engine.rs` | `set_will_builder_sets_config_field` |
| E2 Python username/password/will tuple plus setters | Sync/async clients reuse Will parsing | `test_connect_enhance.py`, local allow-all broker |
| E3 one authoritative public typing stub | `crates/mqtt-py/pyrs_mqtt.pyi` shipped as wheel `__init__.pyi`; maturin module-name in pyproject | Historical default maturin build/import; stub 278 lines then, not a current line count |

**Historical registration, 2026-11-25:** `experimental-inspect` was enabled then
removed. pyo3-stub-gen 0.23.3 failed under abi3-py39 because PyO3 0.30.1 hides
`PyEncodingWarning` behind `#[cfg(Py_3_10)]`. Public `.pyi` is manually maintained;
the previous generator dependency was removed. Documentation reads that stub at build time.

### Python callbacks, connections, and broker features

| Item | Implementation | Historical validation |
| --- | --- | --- |
| A1 on_connect/publish/subscribe/disconnect/log | GIL-safe callback bridge, synchronized slots, sync/async wiring | `test_a1_callbacks.py`, 12 cases including exception safety |
| A2 timeout/reconnect/TLS | `set_connect_timeout`, `reconnect_delay_set`, `tls_set`, `ClientConfig.transport_config` forwarded by connect_once | `test_a2_connect.py` 12 cases; `test_tls.py` 4 cases; config/engine source audit |
| A3 one-shot single/multiple | Temporary Client connect→publish→disconnect, connect_timeout | `test_a3_helpers.py`, 10 cases |
| A4 `$SYS/#` | `sys_topic.rs` + four broker_shared atomics | `sys_topic_subscribable_and_delivers_metrics` |
| A5 MQTT 3.1 `MQIsdp` /3 | `ProtocolVersion::V31`, illegal protocol-name/level pairs rejected; codec v3 body without properties, version preserved | `version_negotiation`, `v31_connect_wire_probe`, `mqtt31_client_connect_and_roundtrip` |
| A6 Native asyncio client | `AsyncClient` connect/publish/publish_properties/subscribe/subscribe_many/unsubscribe/disconnect are native coroutines; `Events.next()` is awaitable and `Events` supports `async for`; sync configuration/accessors and `Client` unchanged | `test_async_client.py`, `test_async_awaitables.py`, `test_suback.py`, `test_unsuback.py`, `test_i18n.py`: await/async-for round trips, loop responsiveness, cancellation/timeout, concurrent gather, reconnect, and localized errors |
| Exception cause chains across threads | Typed `AnyError` (`Box<dyn Error + Send + Sync>`) replaces String channel payloads; `attach_cause_chain`, runtime/connection adapters | `runtime_err_carries_source_chain` two-level `__cause__`; `test_single_invalid_qos_error_cause_chain` RuntimeError plus protocol cause |

!!! note "Historical acceptance and environment"

    Workspace tests, warning-free Clippy, no-default-feature session/proto
    checks, and Python pytest (61 cases) were recorded then. Windows Rust
    mqtt-py tests require `PYO3_PYTHON` and the base interpreter DLL directory
    on PATH; see the release guide. One-way TLS and mTLS round trips were
    exercised by `test_tls.py`. None of these historical counts is a new run.

### Protocol/transport integration regressions

| Item | Implementation / prior defect | Historical validation |
| --- | --- | --- |
| B1 shared wire subscriptions | Broker formerly hardcoded `shared_group: None` at subscribe/unsubscribe/restore. `split_shared_filter` now parses `$share/<group>/<filter>`; router `client_filters` reconstructs `wire_filter` for persistence/deduplication | `test_shared_sub.py` (2): four group messages delivered four times across members, ordinary subscribers each get all; `client_filters_reconstructs_shared_wire_string`; `pub_sub_shared.py` |
| B2 TLS listener resilience | One connection handshake failure formerly killed the entire accept loop. `Listener::accept_or_skip` separates listener `Err` from per-connection `Ok(None)`; broker continues for TLS/WS/WSS | `test_tls_roundtrip` TCP health probe formerly killed listener |
| B3 real TLS/mTLS gate | rustls server, client CA validation, QoS 1; test-only 10-year CA/server/client certs with SAN 127.0.0.1 | 4 cases: valid CA round trip, no-CA zero delivery, mTLS round trip, no-client-cert zero delivery; `pub_sub_tls.py` printed `TLS roundtrip OK` |
| B4 fail-secure CA material | Nonempty ca_pem with zero certificates now returns `TlsConfig`, no silent downgrade | `ca_pem_must_contain_certificate`, `client_cert_material_invalid_rejected` |
| B5 retained/Will/v5 examples | `pub_sub_retain.py`, `pub_sub_lwt.py`, `pub_sub_mqttv5.py` | `test_retain.py` (2), `test_lwt.py` (1, abnormal subprocess via sys.executable), `test_mqttv5_features.py` (2) |
| B6 disconnect window semantics | Fully offline commands wait for reconnect; a failure at the disconnect instant may queue offline; clean-session reconnect does not auto-resubscribe. Old docstring incorrectly promised immediate QueuedOffline | `test_offline_queue.py` (2): threaded waiting publish completes after reconnect; new publication delivered after resubscribe |
| B7 Python MQTT aliases | `"3"/"3.1"`→V31, `"4"/"3.1.1"`→V311, `"5"/"5.0"`→V5, Paho MQTTv31 equivalent | `crates/mqtt-py-core/src/props.rs`, stub, `crates/mqtt-py-core/src/tests.rs::protocol_version_parse`, `test_mqtt31.py`; v5 Python example note and Rust mqtt31 example |
