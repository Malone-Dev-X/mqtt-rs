use bytes::Bytes;
use mqtt_proto::ProtocolVersion;
use mqtt_proto::packet::{Packet, Publish};
use mqtt_proto::qos::QoS;
use mqtt_proto::reason::ReasonCode;
use mqtt_proto::topic::TopicName;

use super::super::{Action, CloseReason, PersistRecord};
use super::qos::handler;
use crate::session::{Session, SessionConfig, SessionRole};

fn session(version: ProtocolVersion) -> Session {
    let mut config = SessionConfig::new(SessionRole::Server);
    config.protocol_version = version;
    Session::new(config)
}

fn publish(qos: QoS, packet_id: Option<u16>) -> Publish {
    Publish::new(
        TopicName::from_utf8_unchecked("sensors/temp"),
        Bytes::from_static(b"22.5"),
        qos,
    )
    .packet_id(packet_id.map(mqtt_proto::PacketId))
}

#[test]
fn qos_handlers_preserve_action_sequences() {
    let mut at_most_once = session(ProtocolVersion::V5);
    let actions =
        handler(QoS::AtMostOnce).handle(&mut at_most_once, publish(QoS::AtMostOnce, None));
    assert!(matches!(actions.as_slice(), [Action::Deliver(_)]));

    let mut at_least_once = session(ProtocolVersion::V5);
    let actions =
        handler(QoS::AtLeastOnce).handle(&mut at_least_once, publish(QoS::AtLeastOnce, Some(1)));
    assert!(matches!(
        actions.as_slice(),
        [
            Action::Persist(PersistRecord::Inbound(_, _)),
            Action::Deliver(_),
            Action::Send(Packet::Puback(_)),
            Action::Persist(PersistRecord::ClearInbound(_)),
        ]
    ));

    let mut exactly_once = session(ProtocolVersion::V5);
    let actions =
        handler(QoS::ExactlyOnce).handle(&mut exactly_once, publish(QoS::ExactlyOnce, Some(2)));
    assert!(matches!(
        actions.as_slice(),
        [
            Action::Persist(PersistRecord::Inbound(_, _)),
            Action::Send(Packet::Pubrec(_)),
        ]
    ));
    assert!(exactly_once.inbound.contains_key(&mqtt_proto::PacketId(2)));
}

#[test]
fn qos1_rejects_in_use_id_with_reason_version_semantics() {
    let mut v5 = session(ProtocolVersion::V5);
    assert!(matches!(
        handler(QoS::AtLeastOnce)
            .handle(&mut v5, publish(QoS::AtLeastOnce, Some(3)))
            .as_slice(),
        [
            Action::Persist(PersistRecord::Inbound(_, _)),
            Action::Deliver(_),
            Action::Send(Packet::Puback(_)),
            Action::Persist(PersistRecord::ClearInbound(_)),
        ]
    ));
    v5.inbound.insert(
        mqtt_proto::PacketId(3),
        crate::session::InboundEntry { pending: None },
    );
    let actions = handler(QoS::AtLeastOnce).handle(&mut v5, publish(QoS::AtLeastOnce, Some(3)));
    assert!(matches!(
        actions.as_slice(),
        [Action::Send(Packet::Puback(ack))] if ack.reason == ReasonCode::PacketIdInUse
    ));

    let mut v3 = session(ProtocolVersion::V311);
    v3.inbound.insert(
        mqtt_proto::PacketId(4),
        crate::session::InboundEntry { pending: None },
    );
    let actions = handler(QoS::AtLeastOnce).handle(&mut v3, publish(QoS::AtLeastOnce, Some(4)));
    assert!(matches!(
        actions.as_slice(),
        [Action::Close(CloseReason::ProtocolError)]
    ));
}

#[test]
fn qos2_preserves_duplicate_and_receive_maximum_rules() {
    let mut limited = session(ProtocolVersion::V5);
    limited.config.receive_maximum = 1;
    let first = handler(QoS::ExactlyOnce).handle(&mut limited, publish(QoS::ExactlyOnce, Some(5)));
    assert_eq!(first.len(), 2);

    let duplicate =
        handler(QoS::ExactlyOnce).handle(&mut limited, publish(QoS::ExactlyOnce, Some(5)));
    assert!(matches!(
        duplicate.as_slice(),
        [Action::Send(Packet::Pubrec(rec))] if rec.reason == ReasonCode::Success
    ));

    let over_quota =
        handler(QoS::ExactlyOnce).handle(&mut limited, publish(QoS::ExactlyOnce, Some(6)));
    assert!(matches!(
        over_quota.as_slice(),
        [Action::Close(CloseReason::ReceiveMaximumExceeded)]
    ));

    let actions =
        handler(QoS::AtLeastOnce).handle(&mut limited, publish(QoS::AtLeastOnce, Some(7)));
    assert!(matches!(
        actions.as_slice(),
        [Action::Close(CloseReason::ReceiveMaximumExceeded)]
    ));
}
