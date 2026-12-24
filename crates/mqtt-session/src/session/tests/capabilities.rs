use super::*;
use mqtt_proto::{Property, ServerCapabilities};

fn message(topic: &str, qos: QoS, retain: bool) -> Message {
    Message::new(
        TopicName::new(topic).unwrap(),
        bytes::Bytes::from_static(b"data"),
        qos,
    )
    .retain(retain)
}

fn limited(property: Property) -> SessionConfig {
    let mut config = SessionConfig::new(SessionRole::Client);
    config.server_capabilities =
        ServerCapabilities::from_connack(&[property].into_iter().collect());
    config
}

fn sent(actions: &[Action]) -> Vec<Publish> {
    actions
        .iter()
        .filter_map(|action| match action {
            Action::Send(Packet::Publish(packet)) => Some(packet.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn capabilities_reconnect_preserves_inflight_ids_and_order_until_compatible() {
    for property in [Property::MaximumQoS(0), Property::RetainAvailable(false)] {
        let mut session = Session::new(SessionConfig::new(SessionRole::Client));
        let first = sent(&session.handle(
            Event::Send(message("first", QoS::AtLeastOnce, true)),
            base(),
        ));
        let second = sent(&session.handle(
            Event::Send(message("second", QoS::AtLeastOnce, false)),
            base(),
        ));
        let bytes = session.buffered_bytes();
        let actions = session.reconnect(limited(property), true, base());
        assert!(
            sent(&actions).is_empty(),
            "incompatible replay escaped: {actions:?}"
        );
        assert_eq!(session.outbound_inflight(), 2);
        assert_eq!(session.buffered_bytes(), bytes);
        assert_ne!(
            session
                .reserve_control(crate::session::ControlKind::Subscribe)
                .unwrap(),
            first[0].packet_id.unwrap()
        );
        let resumed =
            sent(&session.reconnect(SessionConfig::new(SessionRole::Client), true, base()));
        assert_eq!(
            resumed.iter().map(|p| p.topic.as_str()).collect::<Vec<_>>(),
            ["first", "second"]
        );
        assert_eq!(resumed[0].packet_id, first[0].packet_id);
        assert_eq!(resumed[1].packet_id, second[0].packet_id);
        assert!(resumed.iter().all(|p| p.dup));
    }
}

#[test]
fn capabilities_forgotten_session_keeps_incompatible_messages_queued_and_bounded() {
    let mut config = SessionConfig::new(SessionRole::Client);
    config.send_quota = 1;
    config.max_outbound_entries = 2;
    let mut session = Session::new(config.clone());
    session.handle(
        Event::Send(message("first", QoS::ExactlyOnce, false)),
        base(),
    );
    session.handle(
        Event::Send(message("second", QoS::AtLeastOnce, false)),
        base(),
    );
    let bytes = session.buffered_bytes();
    config.server_capabilities = limited(Property::MaximumQoS(1)).server_capabilities;
    let actions = session.reconnect(config.clone(), false, base());
    assert!(sent(&actions).is_empty());
    assert_eq!(session.queued(), 2);
    assert_eq!(session.buffered_bytes(), bytes);
    assert!(!session.can_accept(&message("third", QoS::AtLeastOnce, false)));
    config.server_capabilities = ServerCapabilities::default();
    let actions = session.reconnect(config, false, base());
    let packets = sent(&actions);
    assert_eq!(packets[0].topic.as_str(), "first");
    assert_eq!(packets[0].qos, QoS::ExactlyOnce);
    assert!(!packets[0].dup);
    assert_eq!(session.queued(), 1);
}

#[test]
fn capabilities_blocked_publish_does_not_block_pubrel() {
    let mut session = Session::new(SessionConfig::new(SessionRole::Client));
    session.handle(
        Event::Send(message("blocked", QoS::ExactlyOnce, true)),
        base(),
    );
    let second = sent(&session.handle(
        Event::Send(message("complete", QoS::ExactlyOnce, true)),
        base(),
    ));
    let id = second[0].packet_id.unwrap();
    session.handle(
        Event::Inbound(Packet::Pubrec(mqtt_proto::Pubrec {
            packet_id: id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        base(),
    );
    let actions = session.reconnect(limited(Property::RetainAvailable(false)), true, base());
    assert!(sent(&actions).is_empty());
    assert!(
        actions
            .iter()
            .any(|action| matches!(action, Action::Send(Packet::Pubrel(p)) if p.packet_id == id))
    );
    let actions = session.handle(
        Event::Inbound(Packet::Pubcomp(mqtt_proto::Pubcomp {
            packet_id: id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        base(),
    );
    assert!(sent(&actions).is_empty());
    assert_eq!(session.outbound_inflight(), 1);
}

#[test]
fn capabilities_ack_and_new_publications_cannot_overtake_a_blocked_queue() {
    let mut config = SessionConfig::new(SessionRole::Client).send_quota(1);
    let mut session = Session::new(config.clone());
    let first = sent(&session.handle(
        Event::Send(message("inflight", QoS::AtLeastOnce, false)),
        base(),
    ));
    for (topic, retain) in [("blocked", true), ("following", false)] {
        session.handle(
            Event::Send(message(topic, QoS::AtLeastOnce, retain)),
            base(),
        );
    }
    config.server_capabilities = limited(Property::RetainAvailable(false)).server_capabilities;
    assert_eq!(
        sent(&session.reconnect(config.clone(), true, base())).len(),
        1
    );
    let actions = session.handle(
        Event::Inbound(Packet::Puback(mqtt_proto::Puback {
            packet_id: first[0].packet_id.unwrap(),
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        base(),
    );
    assert!(sent(&actions).is_empty());
    assert_eq!(session.queued(), 2);
    let actions = session.handle(Event::Send(message("new", QoS::AtLeastOnce, false)), base());
    assert!(sent(&actions).is_empty());
    assert_eq!(session.queued(), 3);
    config.server_capabilities = ServerCapabilities::default();
    let resumed = sent(&session.reconnect(config, true, base()));
    assert_eq!(resumed[0].topic.as_str(), "blocked");
    assert_eq!(session.queued(), 2);
}
