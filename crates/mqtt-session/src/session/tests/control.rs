use super::*;
use crate::session::ControlKind;

fn message(qos: QoS) -> Message {
    Message::new(
        TopicName::new("ids/publish").unwrap(),
        bytes::Bytes::from_static(b"pending"),
        qos,
    )
}

fn publish_id(actions: &[Action]) -> PacketId {
    actions
        .iter()
        .find_map(|action| match action {
            Action::Send(Packet::Publish(publish)) => publish.packet_id,
            _ => None,
        })
        .unwrap()
}

#[test]
fn allocator_skips_control_requests_on_wraparound() {
    let mut session = Session::new(SessionConfig::new(SessionRole::Client));
    session.next_packet_id = u16::MAX;
    let subscribe = session.reserve_control(ControlKind::Subscribe).unwrap();
    assert_eq!(subscribe, PacketId(u16::MAX));
    let publish = publish_id(&session.handle(Event::Send(message(QoS::AtLeastOnce)), base()));
    assert_eq!(publish, PacketId(1));
    session.next_packet_id = u16::MAX;
    assert_eq!(
        session.reserve_control(ControlKind::Unsubscribe).unwrap(),
        PacketId(2)
    );
    session.complete_control(subscribe, ControlKind::Subscribe, base());
    session.next_packet_id = u16::MAX;
    assert_eq!(
        session.reserve_control(ControlKind::Subscribe).unwrap(),
        subscribe
    );
}

#[test]
fn control_ack_must_match_kind_and_release_queued_publication() {
    let mut session = Session::new(SessionConfig::new(SessionRole::Client));
    for _ in 0..u16::MAX {
        session.reserve_control(ControlKind::Unsubscribe).unwrap();
    }
    assert!(session.reserve_control(ControlKind::Subscribe).is_err());
    assert!(!session.can_send());
    let pending = message(QoS::AtLeastOnce);
    let bytes = pending.buffered_size();
    assert!(session.handle(Event::Send(pending), base()).is_empty());
    assert_eq!(session.queued(), 1);
    assert_eq!(session.buffered_bytes(), bytes);
    assert!(
        session
            .complete_control(PacketId(1), ControlKind::Subscribe, base())
            .is_empty()
    );
    assert_eq!(session.queued(), 1);
    let actions = session.complete_control(PacketId(1), ControlKind::Unsubscribe, base());
    assert_eq!(publish_id(&actions), PacketId(1));
    assert_eq!(session.queued(), 0);
    assert_eq!(session.outbound_inflight(), 1);
    assert_eq!(session.buffered_bytes(), bytes);
}

#[test]
fn inbound_identifier_and_unknown_ack_do_not_release_control_request() {
    let mut session = Session::new(SessionConfig::new(SessionRole::Client));
    let id = session.reserve_control(ControlKind::Subscribe).unwrap();
    session.handle(
        Event::Inbound(Packet::Publish(
            Publish::new(
                TopicName::new("ids/incoming").unwrap(),
                bytes::Bytes::new(),
                QoS::ExactlyOnce,
            )
            .packet_id(Some(id)),
        )),
        base(),
    );
    session.handle(
        Event::Inbound(Packet::Puback(Puback {
            packet_id: id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        base(),
    );
    assert_eq!(session.inbound_inflight(), 1);
    session.next_packet_id = id.0;
    assert_ne!(session.reserve_control(ControlKind::Subscribe).unwrap(), id);
}

#[test]
fn reconnect_releases_controls_and_preserves_publish_exchange() {
    let mut session = Session::new(SessionConfig::new(SessionRole::Client));
    let publish = publish_id(&session.handle(Event::Send(message(QoS::ExactlyOnce)), base()));
    let control = session.reserve_control(ControlKind::Subscribe).unwrap();
    let actions = session.reconnect(SessionConfig::new(SessionRole::Client), true, base());
    assert_eq!(publish_id(&actions), publish);
    session.next_packet_id = publish.0;
    assert_eq!(
        session.reserve_control(ControlKind::Unsubscribe).unwrap(),
        control
    );
}

#[test]
fn qos2_control_allocator_cannot_reuse_id_before_pubcomp() {
    let mut session = Session::new(SessionConfig::new(SessionRole::Client));
    let id = publish_id(&session.handle(Event::Send(message(QoS::ExactlyOnce)), base()));
    session.handle(
        Event::Inbound(Packet::Pubrec(mqtt_proto::packet::Pubrec {
            packet_id: id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        base(),
    );
    session.next_packet_id = id.0;
    assert_ne!(session.reserve_control(ControlKind::Subscribe).unwrap(), id);
    session.handle(
        Event::Inbound(Packet::Pubcomp(mqtt_proto::packet::Pubcomp {
            packet_id: id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        base(),
    );
    session.next_packet_id = id.0;
    assert_eq!(
        session.reserve_control(ControlKind::Unsubscribe).unwrap(),
        id
    );
}
