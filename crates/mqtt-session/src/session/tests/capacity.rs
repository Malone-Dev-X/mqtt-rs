use super::*;
use mqtt_proto::Property;

fn message() -> Message {
    Message::new(
        TopicName::new("budget").unwrap(),
        bytes::Bytes::from_static(b"data"),
        QoS::AtLeastOnce,
    )
}

#[test]
fn unacknowledged_publications_cannot_bypass_the_entry_budget() {
    let mut config = SessionConfig::new(SessionRole::Client).send_quota(1);
    config.max_outbound_entries = 2;
    let mut session = Session::new(config);
    for _ in 0..2 {
        assert!(
            !session
                .handle(Event::Send(message()), base())
                .iter()
                .any(|a| matches!(a, Action::Close(_)))
        );
    }
    let overflow = session.handle(Event::Send(message()), base());
    assert!(overflow.iter().any(|a| matches!(a, Action::Close(_))));
    assert_eq!(session.queued() + session.outbound_inflight(), 2);
    session.handle(
        Event::Inbound(Packet::Puback(Puback {
            packet_id: PacketId(1),
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        base(),
    );
    assert!(
        !session
            .handle(Event::Send(message()), base())
            .iter()
            .any(|a| matches!(a, Action::Close(_)))
    );
}

#[test]
fn properties_are_charged_before_accepting_a_publication() {
    let mut config = SessionConfig::new(SessionRole::Client);
    config.max_outbound_bytes = 512;
    let mut session = Session::new(config);
    let mut message = message();
    message
        .properties
        .insert(Property::ContentType("x".repeat(1024)))
        .unwrap();
    let actions = session.handle(Event::Send(message), base());
    assert!(actions.iter().any(|a| matches!(a, Action::Close(_))));
    assert_eq!(session.outbound_inflight() + session.queued(), 0);
}

#[test]
fn restored_exchanges_respect_the_same_byte_budget() {
    let mut config = SessionConfig::new(SessionRole::Server);
    config.max_outbound_bytes = 512;
    let mut session = Session::new(config);
    let publish = Publish::new(
        TopicName::new("restore").unwrap(),
        bytes::Bytes::from(vec![0; 1024]),
        QoS::AtLeastOnce,
    )
    .packet_id(Some(PacketId(1)));
    let _ = session.restore_outbound(
        crate::session::StoredOutbound::from_publish(publish),
        base(),
    );
    assert_eq!(session.outbound_inflight(), 0);
}

#[test]
fn qos2_budget_is_released_only_on_completion_across_reconnect() {
    let mut config = SessionConfig::new(SessionRole::Client).send_quota(1);
    config.max_outbound_entries = 1;
    let mut session = Session::new(config.clone());
    let mut message = message();
    message.qos = QoS::ExactlyOnce;
    session.handle(Event::Send(message.clone()), base());
    let charged = session.buffered_bytes();
    assert!(charged > 0);
    session.handle(
        Event::Inbound(Packet::Pubrec(mqtt_proto::packet::Pubrec {
            packet_id: PacketId(1),
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        base(),
    );
    session.reconnect(config, true, base());
    assert_eq!(session.buffered_bytes(), charged);
    assert!(!session.can_accept(&message));
    session.handle(
        Event::Inbound(Packet::Pubcomp(mqtt_proto::packet::Pubcomp {
            packet_id: PacketId(1),
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        base(),
    );
    assert_eq!(session.buffered_bytes(), 0);
    assert!(session.can_accept(&message));
}

#[test]
fn rejected_and_duplicate_acks_release_only_their_own_budget() {
    for qos in [QoS::AtLeastOnce, QoS::ExactlyOnce] {
        let mut config = SessionConfig::new(SessionRole::Client).send_quota(1);
        config.max_outbound_entries = 2;
        let mut session = Session::new(config);
        let mut message = message();
        message.qos = qos;
        for _ in 0..2 {
            session.handle(Event::Send(message.clone()), base());
        }
        let charge = session.buffered_bytes() / 2;
        let ack = match qos {
            QoS::AtLeastOnce => Packet::Puback(Puback {
                packet_id: PacketId(1),
                reason: ReasonCode::NotAuthorized,
                props: Properties::new(),
            }),
            _ => Packet::Pubrec(mqtt_proto::packet::Pubrec {
                packet_id: PacketId(1),
                reason: ReasonCode::NotAuthorized,
                props: Properties::new(),
            }),
        };
        session.handle(Event::Inbound(ack.clone()), base());
        assert_eq!(session.buffered_bytes(), charge);
        assert_eq!(session.queued(), 0);
        assert_eq!(session.outbound_inflight(), 1);
        session.handle(Event::Inbound(ack), base());
        assert_eq!(session.buffered_bytes(), charge);
        session.handle(Event::Send(message), base());
        assert_eq!(session.buffered_bytes(), charge * 2);
        assert_eq!(session.queued(), 1);
    }
}
