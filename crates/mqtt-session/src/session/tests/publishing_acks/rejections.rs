use super::*;
use crate::session::SessionNotice;
use mqtt_proto::{PacketKind, properties::Property};

fn assert_rejection_releases_quota_once(kind: PacketKind) {
    let now = base();
    let mut session = Session::new(SessionConfig::new(SessionRole::Client).send_quota(1));
    let qos = if kind == PacketKind::Puback {
        QoS::AtLeastOnce
    } else {
        QoS::ExactlyOnce
    };
    let packet_id = send(&mut session, qos, now);
    if kind == PacketKind::Pubcomp {
        session.handle(
            Event::Inbound(Packet::Pubrec(Pubrec {
                packet_id,
                reason: ReasonCode::Success,
                props: Properties::new(),
            })),
            now,
        );
    }
    let mut next = qos_message(QoS::AtLeastOnce);
    next.topic = TopicName::new("ack/next").unwrap();
    let queued = session.handle(Event::Send(next.clone()), now);
    assert!(
        !queued
            .iter()
            .any(|action| matches!(action, Action::Send(_)))
    );
    assert_eq!(session.queued(), 1);

    let reason = if kind == PacketKind::Pubcomp {
        ReasonCode::PacketIdNotFound
    } else {
        ReasonCode::NotAuthorized
    };
    let broker_text = "policy 拒绝; id=7";
    let mut props = Properties::new();
    props
        .insert(Property::ReasonString(broker_text.into()))
        .unwrap();
    let packet = match kind {
        PacketKind::Puback => Packet::Puback(Puback {
            packet_id,
            reason,
            props,
        }),
        PacketKind::Pubrec => Packet::Pubrec(Pubrec {
            packet_id,
            reason,
            props,
        }),
        PacketKind::Pubcomp => Packet::Pubcomp(Pubcomp {
            packet_id,
            reason,
            props,
        }),
        _ => unreachable!("publish acknowledgment required"),
    };
    let actions = session.handle(Event::Inbound(packet.clone()), now);
    let notices: Vec<_> = actions
        .iter()
        .filter_map(|action| match action {
            Action::Notify(notice) => Some(notice),
            _ => None,
        })
        .collect();
    assert_eq!(
        notices,
        [&SessionNotice::PublishRejected {
            packet_id,
            reason,
            reason_string: Some(broker_text.into()),
        }]
    );
    assert_eq!(
        actions
            .iter()
            .filter(|action| matches!(
                action, Action::Persist(PersistRecord::ClearOutbound(id)) if *id == packet_id
            ))
            .count(),
        1
    );
    let sent: Vec<_> = actions
        .iter()
        .filter_map(|action| match action {
            Action::Send(packet) => Some(packet),
            _ => None,
        })
        .collect();
    assert_eq!(sent.len(), 1);
    assert!(matches!(sent[0], Packet::Publish(publish) if publish.topic == next.topic));
    assert!(!session.outbound.contains_key(&packet_id));
    assert_eq!(session.outbound_inflight(), 1);
    assert_eq!(session.queued(), 0);
    assert_eq!(session.send_available, 0);

    let duplicate = session.handle(Event::Inbound(packet), now);
    assert!(duplicate.is_empty(), "{duplicate:?}");
    assert_eq!(session.send_available, 0);
    let queued = session.handle(Event::Send(qos_message(QoS::AtLeastOnce)), now);
    assert!(
        !queued
            .iter()
            .any(|action| matches!(action, Action::Send(_)))
    );
    assert_eq!(session.outbound_inflight(), 1);
    assert_eq!(session.queued(), 1);
}

#[test]
fn negative_puback_clears_exchange_without_success_notification() {
    assert_rejection_releases_quota_once(PacketKind::Puback);
}

#[test]
fn negative_pubrec_clears_qos2_without_sending_pubrel() {
    assert_rejection_releases_quota_once(PacketKind::Pubrec);
}

#[test]
fn negative_pubcomp_clears_qos2_without_success_notification() {
    assert_rejection_releases_quota_once(PacketKind::Pubcomp);
}
