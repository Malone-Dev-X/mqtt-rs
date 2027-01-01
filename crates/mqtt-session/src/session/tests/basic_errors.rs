//! Inbound protocol-error boundaries, keep-alive timeout and unknown-ack counting.
use super::*;
use mqtt_proto::ProtocolVersion;

/// QoS>0 PUBLISH without Packet Id → close (405-406 QoS1 / 429-430 QoS2).
#[test]
fn publish_qos_gt0_without_packet_id_closes() {
    for qos in [QoS::AtLeastOnce, QoS::ExactlyOnce] {
        let mut s = Session::new(SessionConfig::new(SessionRole::Server));
        let now = base();
        let p = Publish::new(
            TopicName::new("a").unwrap(),
            bytes::Bytes::from_static(b"x"),
            qos,
        )
        .packet_id(None);
        let a = s.handle(Event::Inbound(Packet::Publish(p)), now);
        assert!(
            a.iter()
                .any(|a| matches!(a, Action::Close(CloseReason::ProtocolError))),
            "qos={qos:?} without packet id must close"
        );
    }
}

/// Inbound Receive Maximum exhausted → close (QoS2 reserves; QoS1/QoS2 trigger 409-412 / 433-436).
#[test]
fn inbound_quota_exceeded_closes_both_qos() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Server).receive_maximum(1));
    let now = base();
    let pubm = |q: QoS, pid: u16| {
        Publish::new(
            TopicName::new("a").unwrap(),
            bytes::Bytes::from_static(b"x"),
            q,
        )
        .packet_id(Some(PacketId(pid)))
    };
    // QoS2 PID1 occupies the only inbound slot.
    let _ = s.handle(
        Event::Inbound(Packet::Publish(pubm(QoS::ExactlyOnce, 1))),
        now,
    );
    assert_eq!(s.inbound_inflight(), 1);
    // QoS1 PID2 → quota full → close (409-412).
    let a = s.handle(
        Event::Inbound(Packet::Publish(pubm(QoS::AtLeastOnce, 2))),
        now,
    );
    assert!(
        a.iter()
            .any(|a| matches!(a, Action::Close(CloseReason::ReceiveMaximumExceeded)))
    );
    // QoS2 PID3 → quota full → close (433-436).
    let b = s.handle(
        Event::Inbound(Packet::Publish(pubm(QoS::ExactlyOnce, 3))),
        now,
    );
    assert!(
        b.iter()
            .any(|a| matches!(a, Action::Close(CloseReason::ReceiveMaximumExceeded)))
    );
}

#[test]
fn unknown_pubrel_still_pubcomp() {
    // In v5, an unknown PUBREL completes with PacketIdNotFound (0x92).
    let mut s = Session::new(SessionConfig::new(SessionRole::Server));
    let now = base();
    let a = s.handle(
        Event::Inbound(Packet::Pubrel(mqtt_proto::packet::Pubrel {
            packet_id: PacketId(99),
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );
    let reason = a.iter().find_map(|a| match a {
        Action::Send(Packet::Pubcomp(p)) => Some(p.reason),
        _ => None,
    });
    assert_eq!(reason, Some(ReasonCode::PacketIdNotFound));
    assert!(!a.iter().any(|a| matches!(a, Action::Deliver(_))));
    assert!(!a.iter().any(|a| matches!(a, Action::Persist(_))));
}

#[test]
fn unknown_pubrel_pubcomp_is_success_in_v3() {
    // MQTT 3 has no PUBCOMP reason code; the packet completes normally.
    let config = SessionConfig {
        protocol_version: mqtt_proto::ProtocolVersion::V311,
        ..SessionConfig::new(SessionRole::Server)
    };
    let mut s = Session::new(config);
    let a = s.handle(
        Event::Inbound(Packet::Pubrel(mqtt_proto::packet::Pubrel {
            packet_id: PacketId(99),
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        base(),
    );
    let reason = a.iter().find_map(|a| match a {
        Action::Send(Packet::Pubcomp(p)) => Some(p.reason),
        _ => None,
    });
    assert_eq!(reason, Some(ReasonCode::Success));
}

#[test]
fn server_keepalive_150x_timeout_closes() {
    let mut s = Session::new(SessionConfig {
        role: SessionRole::Server,
        receive_maximum: 64,
        send_quota: 64,
        keep_alive: Duration::from_secs(10),
        topic_alias_max: 0,
        ..SessionConfig::new(SessionRole::Server)
    });
    let now = base();
    let _ = s.handle(
        Event::Inbound(Packet::Publish(Publish::new(
            TopicName::new("a").unwrap(),
            bytes::Bytes::from_static(b"x"),
            QoS::AtMostOnce,
        ))),
        now,
    );
    // 1.4× does not time out.
    let a = s.handle(Event::Tick, now + Duration::from_secs(14));
    assert!(!a.iter().any(|a| matches!(a, Action::Close(_))));
    // 1.5× times out → close.
    let b = s.handle(Event::Tick, now + Duration::from_secs(15));
    assert!(
        b.iter()
            .any(|a| matches!(a, Action::Close(CloseReason::KeepAliveTimeout)))
    );
}

#[test]
fn inbound_packet_direction_is_enforced_for_both_roles() {
    use mqtt_proto::packet::{Connack, Connect, Suback, Unsuback};
    let now = base();
    let invalid_for_server = [
        Packet::Connect(Connect::new(ProtocolVersion::V5, "second-connect")),
        Packet::Connack(Connack {
            session_present: false,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }),
        Packet::Suback(Suback {
            packet_id: PacketId(1),
            entries: vec![],
            props: Properties::new(),
        }),
        Packet::Unsuback(Unsuback {
            packet_id: PacketId(1),
            entries: vec![],
            props: Properties::new(),
        }),
        Packet::Pingresp,
    ];
    for packet in invalid_for_server {
        let mut s = Session::new(SessionConfig::new(SessionRole::Server));
        let actions = s.handle(Event::Inbound(packet), now);
        assert!(
            actions
                .iter()
                .any(|a| matches!(a, Action::Close(CloseReason::ProtocolError))),
            "server must close on invalid inbound packet"
        );
    }
    let invalid_for_client = [
        Packet::Connect(Connect::new(ProtocolVersion::V5, "unexpected-connect")),
        Packet::Connack(Connack {
            session_present: false,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }),
        Packet::Pingreq,
        Packet::Subscribe(mqtt_proto::packet::Subscribe {
            packet_id: PacketId(1),
            requests: vec![],
            props: Properties::new(),
        }),
        Packet::Unsubscribe(mqtt_proto::packet::Unsubscribe {
            packet_id: PacketId(1),
            filters: vec![],
            props: Properties::new(),
        }),
    ];
    for packet in invalid_for_client {
        let mut s = Session::new(SessionConfig::new(SessionRole::Client));
        let actions = s.handle(Event::Inbound(packet), now);
        assert!(
            actions
                .iter()
                .any(|a| matches!(a, Action::Close(CloseReason::ProtocolError))),
            "client must close on invalid inbound packet"
        );
    }
    let mut client = Session::new(SessionConfig::new(SessionRole::Client));
    assert!(
        client
            .handle(Event::Inbound(Packet::Pingresp), now)
            .is_empty()
    );
}

#[test]
fn unknown_ack_is_counted() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Server));
    let now = base();
    let _ = s.handle(
        Event::Inbound(Packet::Puback(Puback {
            packet_id: PacketId(999),
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );
    assert_eq!(s.unknown_ack_count(), 1);
}

#[test]
fn topic_alias_within_max_delivers() {
    let mut s = Session::new(SessionConfig {
        role: SessionRole::Server,
        receive_maximum: 64,
        send_quota: 64,
        keep_alive: Duration::from_secs(30),
        inbound_topic_alias_max: 4,
        ..SessionConfig::new(SessionRole::Server)
    });
    let now = base();
    let a = s.handle(Event::Inbound(alias_publish("a/b", Some(1))), now);
    // Alias 1 within max=4, nonempty topic → store mapping and deliver, no close.
    assert!(a.iter().any(|a| matches!(a, Action::Deliver(_))));
    assert!(
        !a.iter()
            .any(|a| matches!(a, Action::Close(CloseReason::ProtocolError)))
    );
}

#[test]
fn topic_alias_exceeds_local_max_closes() {
    // Default inbound_topic_alias_max=0: any alias>0 uses Topic Alias invalid.
    let mut s = Session::new(SessionConfig::new(SessionRole::Server));
    let now = base();
    let a = s.handle(Event::Inbound(alias_publish("a", Some(1))), now);
    assert!(
        a.iter()
            .any(|a| matches!(a, Action::Close(CloseReason::TopicAliasInvalid)))
    );
}

#[test]
fn alias_maps_reset_on_reconnect() {
    let mut s = Session::new(SessionConfig {
        role: SessionRole::Client,
        receive_maximum: 64,
        send_quota: 64,
        keep_alive: Duration::from_secs(30),
        topic_alias_max: 4,
        ..SessionConfig::new(SessionRole::Client)
    });
    let now = base();
    // Trigger outbound alias allocation.
    let _ = s.handle(
        Event::Send(Message::new(
            TopicName::new("t/x").unwrap(),
            bytes::Bytes::from_static(b"y"),
            QoS::AtLeastOnce,
        )),
        now,
    );
    assert!(!s.alias_out.is_empty());
    let _ = s.handle(Event::Reconnect, now);
    assert!(s.alias_out.is_empty());
}

/// Client idle beyond keep_alive → PINGREQ (532, 538-539, 542).
#[test]
fn client_keepalive_idle_sends_pingreq() {
    let mut s =
        Session::new(SessionConfig::new(SessionRole::Client).keep_alive(Duration::from_secs(10)));
    let now = base();
    let _ = s.handle(
        Event::Inbound(Packet::Publish(Publish::new(
            TopicName::new("a").unwrap(),
            bytes::Bytes::from_static(b"x"),
            QoS::AtMostOnce,
        ))),
        now,
    );
    let a = s.handle(Event::Tick, now + Duration::from_secs(11));
    assert!(a.iter().any(|a| matches!(a, Action::Send(Packet::Pingreq))));
}

/// Inbound aliases: close on alias0+empty topic (607); resolve known aliases (617-618); close on unknown (619).
#[test]
fn inbound_alias_resolve_and_unknown() {
    let mut s = Session::new(SessionConfig {
        inbound_topic_alias_max: 4,
        ..SessionConfig::new(SessionRole::Server)
    });
    let now = base();
    // alias0 + empty topic → close.
    let p0 = Publish::new(
        TopicName::from_utf8_unchecked(""),
        bytes::Bytes::from_static(b"x"),
        QoS::AtMostOnce,
    );
    assert!(
        s.handle(Event::Inbound(Packet::Publish(p0)), now)
            .iter()
            .any(|a| matches!(a, Action::Close(CloseReason::ProtocolError)))
    );
    // Register alias_in[1]="a/b" (nonempty topic + alias1).
    let _ = s.handle(Event::Inbound(alias_publish("a/b", Some(1))), now);
    // Empty topic + known alias1 → resolve to a/b and deliver.
    let p_known = empty_topic_alias(1);
    assert!(
        s.handle(Event::Inbound(p_known), now)
            .iter()
            .any(|a| matches!(a, Action::Deliver(_)))
    );
    // Empty topic + unknown alias2 (≤max but unmapped) → close.
    let p_unknown = empty_topic_alias(2);
    assert!(
        s.handle(Event::Inbound(p_unknown), now)
            .iter()
            .any(|a| matches!(a, Action::Close(CloseReason::ProtocolError)))
    );
}

/// Outbound aliases: reuse matching slots (635-640); new topics take new slots (642-648).
#[test]
fn outbound_alias_reuse_and_insert_slots() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client).topic_alias_max(2));
    let now = base();
    let send = |s: &mut Session, t: &str| {
        s.handle(
            Event::Send(Message::new(
                TopicName::new(t).unwrap(),
                bytes::Bytes::from_static(b"a"),
                QoS::AtMostOnce,
            )),
            now,
        );
    };
    send(&mut s, "t/1");
    assert_eq!(s.alias_out.len(), 1); // New slot.
    send(&mut s, "t/1");
    assert_eq!(s.alias_out.len(), 1); // Reuse slot 1, no new slot.
    send(&mut s, "t/2");
    assert_eq!(s.alias_out.len(), 2); // New slot 2.
}

/// Unknown PUBREC releases an MQTT 5 exchange with Packet Identifier not found; unknown PUBCOMP is counted.
#[test]
fn unknown_pubrec_pubcomp_counted() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client));
    let now = base();
    let actions = s.handle(
        Event::Inbound(Packet::Pubrec(mqtt_proto::packet::Pubrec {
            packet_id: PacketId(777),
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );
    assert!(matches!(
        actions.as_slice(),
        [Action::Send(Packet::Pubrel(rel))]
            if rel.packet_id == PacketId(777) && rel.reason == ReasonCode::PacketIdNotFound
    ));
    assert_eq!(s.unknown_ack_count(), 1);
    let actions = s.handle(
        Event::Inbound(Packet::Pubcomp(mqtt_proto::packet::Pubcomp {
            packet_id: PacketId(778),
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );
    assert!(actions.is_empty());
    assert_eq!(s.unknown_ack_count(), 2);

    let mut v3 = Session::new(SessionConfig {
        protocol_version: ProtocolVersion::V311,
        ..SessionConfig::new(SessionRole::Server)
    });
    let actions = v3.handle(
        Event::Inbound(Packet::Pubrec(mqtt_proto::packet::Pubrec {
            packet_id: PacketId(779),
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );
    assert!(matches!(
        actions.as_slice(),
        [Action::Send(Packet::Pubrel(rel))]
            if rel.packet_id == PacketId(779) && rel.reason == ReasonCode::Success
    ));
}
