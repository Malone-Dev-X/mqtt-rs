use super::*;
use mqtt_proto::packet::{Puback, Pubcomp, Pubrec};
use mqtt_proto::properties::Properties;

mod rejections;

fn qos_message(qos: QoS) -> Message {
    Message::new(
        TopicName::new("ack/test").unwrap(),
        bytes::Bytes::from_static(b"payload"),
        qos,
    )
}

fn send(session: &mut Session, qos: QoS, now: Instant) -> PacketId {
    let actions = session.handle(Event::Send(qos_message(qos)), now);
    assert!(
        actions
            .iter()
            .any(|action| matches!(action, Action::Send(Packet::Publish(_))))
    );
    *session.outbound.keys().next().unwrap()
}

#[test]
fn wrong_stage_puback_keeps_qos2_inflight_and_quota() {
    let now = base();
    let mut session = Session::new(SessionConfig::new(SessionRole::Client).send_quota(1));
    let packet_id = send(&mut session, QoS::ExactlyOnce, now);

    let actions = session.handle(
        Event::Inbound(Packet::Puback(Puback {
            packet_id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );

    assert!(
        actions
            .iter()
            .any(|action| matches!(action, Action::Close(CloseReason::ProtocolError)))
    );
    assert_eq!(session.outbound_inflight(), 1);
    let queued = session.handle(Event::Send(qos_message(QoS::AtLeastOnce)), now);
    assert!(
        !queued
            .iter()
            .any(|action| matches!(action, Action::Send(_)))
    );
    assert_eq!(session.queued(), 1);
}

#[test]
fn wrong_stage_pubrec_closes_without_removing_qos1_publish() {
    let now = base();
    let mut session = Session::new(SessionConfig::new(SessionRole::Client));
    let packet_id = send(&mut session, QoS::AtLeastOnce, now);

    let actions = session.handle(
        Event::Inbound(Packet::Pubrec(Pubrec {
            packet_id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );

    assert!(
        actions
            .iter()
            .any(|action| matches!(action, Action::Close(CloseReason::ProtocolError)))
    );
    assert_eq!(session.outbound_inflight(), 1);
}

#[test]
fn duplicate_successful_pubrec_retransmits_pubrel() {
    let now = base();
    let mut session = Session::new(SessionConfig::new(SessionRole::Client));
    let packet_id = send(&mut session, QoS::ExactlyOnce, now);
    let ack = || {
        Event::Inbound(Packet::Pubrec(Pubrec {
            packet_id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
    };

    let first = session.handle(ack(), now);
    let duplicate = session.handle(ack(), now);

    assert!(
        first
            .iter()
            .any(|action| matches!(action, Action::Send(Packet::Pubrel(_))))
    );
    assert!(
        duplicate
            .iter()
            .any(|action| matches!(action, Action::Send(Packet::Pubrel(_))))
    );
    assert_eq!(session.outbound_inflight(), 1);
}

#[test]
fn wrong_stage_pubcomp_keeps_qos2_awaiting_pubrec() {
    let now = base();
    let mut session = Session::new(SessionConfig::new(SessionRole::Client));
    let packet_id = send(&mut session, QoS::ExactlyOnce, now);

    let actions = session.handle(
        Event::Inbound(Packet::Pubcomp(Pubcomp {
            packet_id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );

    assert!(
        actions
            .iter()
            .any(|action| matches!(action, Action::Close(CloseReason::ProtocolError)))
    );
    assert_eq!(session.outbound_inflight(), 1);
}
