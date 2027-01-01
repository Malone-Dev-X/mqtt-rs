//! Foundational QoS/PID/reconnect/control tests that need direct access to
//! `Session` internals (`outbound`, `alloc_packet_id`).
use super::*;

#[test]
fn qos0_immediate_deliver_no_inflight() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Server));
    let now = base();
    let actions = s.handle(
        Event::Inbound(Packet::Publish(Publish::new(
            TopicName::new("a/b").unwrap(),
            bytes::Bytes::from_static(b"x"),
            QoS::AtMostOnce,
        ))),
        now,
    );
    assert_eq!(actions.len(), 1);
    assert!(matches!(actions[0], Action::Deliver(_)));
    assert_eq!(s.inbound_inflight(), 0);
}

#[test]
fn qos1_inbound_persist_deliver_puback() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Server));
    let now = base();
    let actions = s.handle(
        Event::Inbound(Packet::Publish(
            Publish::new(
                TopicName::new("a").unwrap(),
                bytes::Bytes::from_static(b"x"),
                QoS::AtLeastOnce,
            )
            .packet_id(Some(PacketId(1))),
        )),
        now,
    );
    // Persist → deliver → PUBACK.
    assert!(matches!(
        actions[0],
        Action::Persist(PersistRecord::Inbound(_, _))
    ));
    assert!(matches!(actions[1], Action::Deliver(_)));
    assert!(matches!(actions[2], Action::Send(Packet::Puback(_))));
    assert_eq!(s.inbound_inflight(), 0);
}

#[test]
fn qos2_full_handshake_idempotent() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Server));
    let now = base();
    let pubm = || {
        Publish::new(
            TopicName::new("a").unwrap(),
            bytes::Bytes::from_static(b"x"),
            QoS::ExactlyOnce,
        )
        .packet_id(Some(PacketId(5)))
    };
    // First PUBLISH → persist + PUBREC.
    let a1 = s.handle(Event::Inbound(Packet::Publish(pubm())), now);
    assert!(matches!(a1[0], Action::Persist(_)));
    assert!(matches!(a1[1], Action::Send(Packet::Pubrec(_))));
    assert_eq!(s.inbound_inflight(), 1);
    // Duplicate PUBLISH → resend PUBREC only, no redelivery.
    let a2 = s.handle(Event::Inbound(Packet::Publish(pubm())), now);
    assert_eq!(a2.len(), 1);
    assert!(matches!(a2[0], Action::Send(Packet::Pubrec(_))));
    assert_eq!(s.inbound_inflight(), 1);
    // PUBREL → deliver + PUBCOMP.
    let a3 = s.handle(
        Event::Inbound(Packet::Pubrel(mqtt_proto::packet::Pubrel {
            packet_id: PacketId(5),
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );
    assert!(a3.iter().any(|a| matches!(a, Action::Deliver(_))));
    assert!(
        a3.iter()
            .any(|a| matches!(a, Action::Send(Packet::Pubcomp(_))))
    );
    assert_eq!(s.inbound_inflight(), 0);
}

#[test]
fn send_available_tracks_outbound_quota_release() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client).send_quota(1));
    let now = base();
    assert_eq!(s.send_available(), 1);
    assert!(s.can_send());
    let _ = s.handle(
        Event::Send(Message::new(
            TopicName::new("t").unwrap(),
            bytes::Bytes::from_static(b"y"),
            QoS::AtLeastOnce,
        )),
        now,
    );
    assert_eq!(s.send_available(), 0);
    assert!(!s.can_send());
    let pid = s.outbound.keys().next().copied().unwrap();
    let _ = s.handle(
        Event::Inbound(Packet::Puback(Puback {
            packet_id: pid,
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );
    assert_eq!(s.send_available(), 1);
    assert!(s.can_send());
}

#[test]
fn qos1_outbound_waits_for_puback_without_online_retry() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client));
    let now = base();
    let send_actions = s.handle(
        Event::Send(Message::new(
            TopicName::new("t").unwrap(),
            bytes::Bytes::from_static(b"y"),
            QoS::AtLeastOnce,
        )),
        now,
    );
    assert!(
        send_actions
            .iter()
            .any(|a| matches!(a, Action::Send(Packet::Publish(_))))
    );
    assert_eq!(s.outbound_inflight(), 1);
    // Early tick: no retransmission.
    let early = s.handle(Event::Tick, now + Duration::from_millis(200));
    assert!(
        !early
            .iter()
            .any(|a| matches!(a, Action::Send(Packet::Publish(p)) if p.dup))
    );
    // A timer never retransmits on the same network connection.
    let late = s.handle(Event::Tick, now + Duration::from_secs(2));
    let dup_pub = late
        .iter()
        .any(|a| matches!(a, Action::Send(Packet::Publish(p)) if p.dup));
    assert!(!dup_pub);
    // PUBACK → clear outbound, restore quota.
    let pid = s.outbound.keys().next().copied();
    if let Some(pid) = pid {
        let _ = s.handle(
            Event::Inbound(Packet::Puback(Puback {
                packet_id: pid,
                reason: ReasonCode::Success,
                props: Properties::new(),
            })),
            now,
        );
        assert_eq!(s.outbound_inflight(), 0);
    }
}

#[test]
fn qos2_outbound_two_phase() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client));
    let now = base();
    let a = s.handle(
        Event::Send(Message::new(
            TopicName::new("t").unwrap(),
            bytes::Bytes::from_static(b"y"),
            QoS::ExactlyOnce,
        )),
        now,
    );
    assert!(
        a.iter()
            .any(|a| matches!(a, Action::Send(Packet::Publish(_))))
    );
    // PUBREC → PUBREL
    let pid = s.outbound.keys().next().copied().unwrap();
    let b = s.handle(
        Event::Inbound(Packet::Pubrec(mqtt_proto::packet::Pubrec {
            packet_id: pid,
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );
    assert!(
        b.iter()
            .any(|a| matches!(a, Action::Send(Packet::Pubrel(_))))
    );
    // PUBCOMP → complete.
    let c = s.handle(
        Event::Inbound(Packet::Pubcomp(mqtt_proto::packet::Pubcomp {
            packet_id: pid,
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );
    assert!(
        c.iter()
            .any(|a| matches!(a, Action::Persist(PersistRecord::ClearOutbound(_))))
    );
    assert_eq!(s.outbound_inflight(), 0);
}

#[test]
fn send_quota_backpressure_queues() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client).send_quota(1));
    let now = base();
    for _ in 0..3 {
        let _ = s.handle(
            Event::Send(Message::new(
                TopicName::new("t").unwrap(),
                bytes::Bytes::from_static(b"y"),
                QoS::AtLeastOnce,
            )),
            now,
        );
    }
    assert_eq!(s.outbound_inflight(), 1);
    assert_eq!(s.queued(), 2);
}

#[test]
fn reconnect_replays_inflight_dup1() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client));
    let now = base();
    let _ = s.handle(
        Event::Send(Message::new(
            TopicName::new("t").unwrap(),
            bytes::Bytes::from_static(b"y"),
            QoS::AtLeastOnce,
        )),
        now,
    );
    assert_eq!(s.outbound_inflight(), 1);
    let replay = s.handle(Event::Reconnect, now);
    assert_eq!(replay.len(), 1);
    match &replay[0] {
        Action::Send(Packet::Publish(p)) => assert!(p.dup),
        _ => panic!("expected publish replay"),
    }
}

#[test]
fn alloc_packet_id_skips_in_use() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client));
    let now = base();
    let _ = s.handle(
        Event::Send(Message::new(
            TopicName::new("t").unwrap(),
            bytes::Bytes::from_static(b"y"),
            QoS::AtLeastOnce,
        )),
        now,
    );
    let first = *s.outbound.keys().next().unwrap();
    let second = s.alloc_packet_id().unwrap();
    assert_ne!(first, second);
}

/// Client QoS0 sends immediately without inflight (handle_send QoS0 branch, 255-266).
#[test]
fn qos0_outbound_send_client_no_inflight() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client));
    let now = base();
    let a = s.handle(
        Event::Send(Message::new(
            TopicName::new("t").unwrap(),
            bytes::Bytes::from_static(b"y"),
            QoS::AtMostOnce,
        )),
        now,
    );
    assert!(a.iter().any(|a| matches!(
        a,
        Action::Send(Packet::Publish(p))
            if p.qos == QoS::AtMostOnce && p.packet_id.is_none()
    )));
    assert_eq!(s.outbound_inflight(), 0);
}

/// QoS2 awaiting PUBCOMP remains pending without an online retry.
#[test]
fn qos2_tick_does_not_retransmit_pubrel() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client));
    let now = base();
    let _ = s.handle(
        Event::Send(Message::new(
            TopicName::new("t").unwrap(),
            bytes::Bytes::from_static(b"y"),
            QoS::ExactlyOnce,
        )),
        now,
    );
    let pid = s.outbound.keys().next().copied().unwrap();
    let _ = s.handle(
        Event::Inbound(Packet::Pubrec(mqtt_proto::packet::Pubrec {
            packet_id: pid,
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );
    let late = s.handle(Event::Tick, now + Duration::from_secs(2));
    assert!(
        !late
            .iter()
            .any(|a| matches!(a, Action::Send(Packet::Pubrel(_))))
    );
}

/// QoS2 AwaitingPubcomp: reconnect replays PUBREL (559-563).
#[test]
fn qos2_reconnect_replay_pubrel() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client));
    let now = base();
    let _ = s.handle(
        Event::Send(Message::new(
            TopicName::new("t").unwrap(),
            bytes::Bytes::from_static(b"y"),
            QoS::ExactlyOnce,
        )),
        now,
    );
    let pid = s.outbound.keys().next().copied().unwrap();
    let _ = s.handle(
        Event::Inbound(Packet::Pubrec(mqtt_proto::packet::Pubrec {
            packet_id: pid,
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );
    let a = s.handle(Event::Reconnect, now);
    assert!(
        a.iter()
            .any(|a| matches!(a, Action::Send(Packet::Pubrel(_))))
    );
}

/// Config builder chain (receive_maximum / keep_alive / topic_alias_max) (63-87).
#[test]
fn config_builders_chain() {
    let c = SessionConfig::new(SessionRole::Client)
        .receive_maximum(16)
        .keep_alive(Duration::from_secs(30))
        .topic_alias_max(4);
    assert_eq!(c.receive_maximum, 16);
    assert_eq!(c.keep_alive, Duration::from_secs(30));
    assert_eq!(c.topic_alias_max, 4);
}

/// send_quota=0 means unlimited outbound quota (206-207).
#[test]
fn send_quota_zero_means_unlimited() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client).send_quota(0));
    let now = base();
    let _ = s.handle(
        Event::Send(Message::new(
            TopicName::new("t").unwrap(),
            bytes::Bytes::from_static(b"y"),
            QoS::AtLeastOnce,
        )),
        now,
    );
    assert_eq!(s.outbound_inflight(), 1);
}

/// Subscribe/Unsubscribe events are session-layer no-ops (258).
#[test]
fn subscribe_unsubscribe_events_noop() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Server));
    let now = base();
    assert!(s.handle(Event::Subscribe(vec![]), now).is_empty());
    assert!(s.handle(Event::Unsubscribe(vec![]), now).is_empty());
}

/// PINGREQ→PINGRESP on a server session; invalid server-role directions close.
#[test]
fn pingreq_pingresp_inbound() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Server));
    let now = base();
    let a = s.handle(Event::Inbound(Packet::Pingreq), now);
    assert!(
        a.iter()
            .any(|a| matches!(a, Action::Send(Packet::Pingresp)))
    );
    for packet in [
        Packet::Pingresp,
        Packet::Suback(mqtt_proto::packet::Suback {
            packet_id: PacketId(3),
            entries: vec![],
            props: Properties::new(),
        }),
    ] {
        let actions = s.handle(Event::Inbound(packet), now);
        assert!(
            actions
                .iter()
                .any(|a| matches!(a, Action::Close(CloseReason::ProtocolError)))
        );
    }
}

/// Drain the outbound queue after PUBACK releases quota (331, 484).
#[test]
fn puback_drains_send_queue() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client).send_quota(1));
    let now = base();
    let msg = |b: u8| {
        Message::new(
            TopicName::new("t").unwrap(),
            bytes::Bytes::from(vec![b]),
            QoS::AtLeastOnce,
        )
    };
    let _ = s.handle(Event::Send(msg(b'a')), now); // inflight
    let _ = s.handle(Event::Send(msg(b'b')), now); // queued
    assert_eq!(s.outbound_inflight(), 1);
    assert_eq!(s.queued(), 1);
    let pid = s.outbound.keys().next().copied().unwrap();
    let a = s.handle(
        Event::Inbound(Packet::Puback(mqtt_proto::packet::Puback {
            packet_id: pid,
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );
    assert_eq!(s.queued(), 0);
    assert!(a
        .iter()
        .any(|a| matches!(a, Action::Send(Packet::Publish(p)) if p.payload == bytes::Bytes::from_static(b"b"))));
}

/// QoS2 awaiting PUBREC remains pending without an online retry.
#[test]
fn qos2_awaiting_pubrec_does_not_retry_online() {
    let mut s = Session::new(SessionConfig::new(SessionRole::Client));
    let now = base();
    let _ = s.handle(
        Event::Send(Message::new(
            TopicName::new("t").unwrap(),
            bytes::Bytes::from_static(b"y"),
            QoS::ExactlyOnce,
        )),
        now,
    );
    let late = s.handle(Event::Tick, now + Duration::from_secs(2));
    assert!(
        !late
            .iter()
            .any(|a| matches!(a, Action::Send(Packet::Publish(p)) if p.dup))
    );
}
