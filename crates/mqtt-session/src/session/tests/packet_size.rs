use super::*;
use crate::SessionError;
use crate::session::SessionNotice;
use mqtt_proto::{PropertyId, ProtocolVersion};

fn message(topic: &str, size: usize, qos: QoS) -> Message {
    Message::new(
        TopicName::new(topic).unwrap(),
        bytes::Bytes::from(vec![0; size]),
        qos,
    )
}

fn sent(actions: &[Action]) -> Vec<Publish> {
    actions
        .iter()
        .filter_map(|a| {
            if let Action::Send(Packet::Publish(p)) = a {
                Some(p.clone())
            } else {
                None
            }
        })
        .collect()
}

#[test]
fn rejection_has_no_id_quota_bytes_queue_or_alias_side_effects() {
    for qos in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce] {
        let mut session = Session::new(
            SessionConfig::new(SessionRole::Client)
                .max_packet_size(10)
                .topic_alias_max(2),
        );
        let large = message("t", 6, qos);
        assert!(matches!(
            session.validate_outbound(&large),
            Err(SessionError::PacketTooLarge { max: 10, .. })
        ));
        assert!(!session.can_accept(&large));
        let before = (
            session.next_packet_id,
            session.send_available,
            session.buffered_bytes(),
        );
        let actions = session.handle(Event::Send(large), base());
        assert!(sent(&actions).is_empty());
        assert!(
            !actions
                .iter()
                .any(|a| matches!(a, Action::Notify(SessionNotice::Published { .. })))
        );
        assert_eq!(
            (
                session.next_packet_id,
                session.send_available,
                session.buffered_bytes()
            ),
            before
        );
        assert_eq!(session.outbound_inflight(), 0);
        assert_eq!(session.queued(), 0);
        assert!(session.alias_out.is_empty());
        let actions = session.handle(Event::Send(message("t", 0, qos)), base());
        assert_eq!(sent(&actions).len(), 1);
    }
}

#[test]
fn exact_frame_fit_omits_automatic_alias_without_consuming_a_slot() {
    let mut session = Session::new(
        SessionConfig::new(SessionRole::Client)
            .max_packet_size(8)
            .topic_alias_max(2),
    );
    let packets = sent(&session.handle(Event::Send(message("t", 0, QoS::AtLeastOnce)), base()));
    assert_eq!(packets[0].encoded_len(ProtocolVersion::V5).unwrap(), 8);
    assert!(packets[0].props.get(PropertyId::TopicAlias).is_none());
    assert!(session.alias_out.is_empty());
}

#[test]
fn smaller_reconnect_preserves_fifo_ids_bytes_and_independent_pubrel() {
    let mut session = Session::new(SessionConfig::new(SessionRole::Client).send_quota(3));
    let first = sent(&session.handle(Event::Send(message("first", 20, QoS::AtLeastOnce)), base()));
    let second = sent(&session.handle(Event::Send(message("x", 0, QoS::AtLeastOnce)), base()));
    let third = sent(&session.handle(
        Event::Send(message("complete", 20, QoS::ExactlyOnce)),
        base(),
    ));
    let id = third[0].packet_id.unwrap();
    session.handle(
        Event::Inbound(Packet::Pubrec(mqtt_proto::Pubrec {
            packet_id: id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        base(),
    );
    session.handle(Event::Send(message("queued", 0, QoS::AtLeastOnce)), base());
    let bytes = session.buffered_bytes();
    let config = SessionConfig::new(SessionRole::Client).max_packet_size(10);
    let actions = session.reconnect(config, true, base());
    assert!(sent(&actions).is_empty());
    assert!(
        actions
            .iter()
            .any(|a| matches!(a, Action::Send(Packet::Pubrel(p)) if p.packet_id == id))
    );
    assert_eq!(session.buffered_bytes(), bytes);
    assert_eq!(session.send_available, 64);
    let actions = session.reconnect(SessionConfig::new(SessionRole::Client), true, base());
    let packets = sent(&actions);
    assert_eq!(
        packets.iter().map(|p| p.topic.as_str()).collect::<Vec<_>>(),
        ["first", "x", "queued"]
    );
    assert_eq!(packets[0].packet_id, first[0].packet_id);
    assert_eq!(packets[1].packet_id, second[0].packet_id);
}

#[test]
fn forgotten_session_does_not_allocate_ids_until_the_head_fits() {
    let mut session = Session::new(SessionConfig::new(SessionRole::Client).send_quota(1));
    session.handle(Event::Send(message("head", 30, QoS::AtLeastOnce)), base());
    session.handle(Event::Send(message("tail", 0, QoS::AtLeastOnce)), base());
    let bytes = session.buffered_bytes();
    let actions = session.reconnect(
        SessionConfig::new(SessionRole::Client).max_packet_size(12),
        false,
        base(),
    );
    assert!(sent(&actions).is_empty());
    assert_eq!(session.queued(), 2);
    assert_eq!(session.next_packet_id, 1);
    assert_eq!(session.buffered_bytes(), bytes);
    let actions = session.reconnect(SessionConfig::new(SessionRole::Client), false, base());
    assert_eq!(
        sent(&actions)
            .iter()
            .map(|p| p.topic.as_str())
            .collect::<Vec<_>>(),
        ["head", "tail"]
    );
}

#[test]
fn qos0_cannot_overtake_a_deferred_publish() {
    let mut session = Session::new(SessionConfig::new(SessionRole::Client));
    session.handle(Event::Send(message("head", 30, QoS::AtLeastOnce)), base());
    session.reconnect(
        SessionConfig::new(SessionRole::Client).max_packet_size(12),
        true,
        base(),
    );
    let actions = session.handle(Event::Send(message("tail", 0, QoS::AtMostOnce)), base());
    assert!(sent(&actions).is_empty());
    assert_eq!(session.queued(), 1);
    let actions = session.reconnect(SessionConfig::new(SessionRole::Client), true, base());
    assert_eq!(
        sent(&actions)
            .iter()
            .map(|p| p.topic.as_str())
            .collect::<Vec<_>>(),
        ["head", "tail"]
    );
    assert_eq!(session.queued(), 0);
    assert!(sent(&actions)[1].packet_id.is_none());
}

#[test]
fn mqtt3_sizing_omits_the_mqtt5_property_prefix() {
    let mut config = SessionConfig::new(SessionRole::Client).max_packet_size(7);
    config.protocol_version = ProtocolVersion::V311;
    let session = Session::new(config);
    session
        .validate_outbound(&message("t", 0, QoS::AtLeastOnce))
        .unwrap();
}
