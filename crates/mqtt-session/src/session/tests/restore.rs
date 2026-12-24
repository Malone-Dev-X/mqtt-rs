use super::*;
use crate::session::{OutboundPhase, StoredOutbound};
use mqtt_proto::packet::Pubrel;

#[test]
fn qos1_collision_preserves_restored_qos2_until_release() {
    use mqtt_proto::ProtocolVersion;
    for version in [ProtocolVersion::V5, ProtocolVersion::V311] {
        let mut config = SessionConfig::new(SessionRole::Server);
        config.protocol_version = version;
        let mut session = Session::new(config);
        let pid = PacketId(42);
        let publish = |qos| {
            Publish::new(
                TopicName::new("restore/in").unwrap(),
                bytes::Bytes::from_static(b"saved"),
                qos,
            )
            .packet_id(Some(pid))
        };
        session.restore_inbound(publish(QoS::ExactlyOnce));
        let now = base();
        let actions = session.handle(
            Event::Inbound(Packet::Publish(publish(QoS::AtLeastOnce))),
            now,
        );
        if version == ProtocolVersion::V5 {
            assert!(
                matches!(actions.as_slice(), [Action::Send(Packet::Puback(ack))] if ack.packet_id == pid && ack.reason == ReasonCode::PacketIdInUse),
                "{actions:?}"
            );
        } else {
            assert!(matches!(
                actions.as_slice(),
                [Action::Close(CloseReason::ProtocolError)]
            ));
            session.handle(Event::Reconnect, now);
        }
        let release = Event::Inbound(Packet::Pubrel(Pubrel {
            packet_id: pid,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }));
        assert!(
            session
                .handle(release, now)
                .iter()
                .any(|a| matches!(a, Action::Deliver(_)))
        );
    }
}

#[test]
fn stored_publish_restores_original_id_and_dup_without_reallocating() {
    let mut session = Session::new(SessionConfig::new(SessionRole::Server));
    let now = base();
    assert!(
        session
            .restore_outbound(
                StoredOutbound {
                    publish: Publish::new(
                        TopicName::new("restore/out").unwrap(),
                        bytes::Bytes::from_static(b"saved"),
                        QoS::AtLeastOnce,
                    )
                    .packet_id(Some(PacketId(54321))),
                    phase: OutboundPhase::AwaitingPuback,
                    sequence: 42,
                },
                now,
            )
            .is_ok()
    );
    let actions = session.handle(Event::Reconnect, now);
    assert!(actions.iter().any(|a| matches!(a, Action::Send(Packet::Publish(p)) if p.packet_id == Some(PacketId(54321)) && p.dup && p.payload.as_ref() == b"saved")));
    assert_eq!(session.outbound_inflight(), 1);
}

#[test]
fn restored_inbound_qos2_waits_for_pubrel_and_delivers_once() {
    let mut session = Session::new(SessionConfig::new(SessionRole::Server));
    session.restore_inbound(
        Publish::new(
            TopicName::new("restore/in").unwrap(),
            bytes::Bytes::from_static(b"saved"),
            QoS::ExactlyOnce,
        )
        .packet_id(Some(PacketId(42))),
    );
    let now = base();
    assert!(session.handle(Event::Reconnect, now).is_empty());
    let rel = || {
        Event::Inbound(Packet::Pubrel(Pubrel {
            packet_id: PacketId(42),
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
    };
    let first = session.handle(rel(), now);
    let duplicate = session.handle(rel(), now);
    assert_eq!(
        first
            .iter()
            .filter(|a| matches!(a, Action::Deliver(_)))
            .count(),
        1
    );
    assert!(!duplicate.iter().any(|a| matches!(a, Action::Deliver(_))));
    for actions in [first, duplicate] {
        assert!(
            actions.iter().any(
                |a| matches!(a, Action::Send(Packet::Pubcomp(p)) if p.packet_id == PacketId(42))
            )
        );
    }
}
