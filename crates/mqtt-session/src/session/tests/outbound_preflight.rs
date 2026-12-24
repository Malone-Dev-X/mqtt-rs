use super::*;
use crate::session::SessionNotice;
use mqtt_proto::{Property, ProtocolVersion};

const VERSIONS: [ProtocolVersion; 3] = [
    ProtocolVersion::V31,
    ProtocolVersion::V311,
    ProtocolVersion::V5,
];
const QUALITIES: [QoS; 3] = [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce];

fn message(qos: QoS) -> Message {
    Message::new(TopicName::new("t").unwrap(), bytes::Bytes::new(), qos)
}

fn assert_untouched(session: &Session) {
    assert_eq!(session.next_packet_id, 1);
    assert_eq!(session.send_available, 64);
    assert_eq!(session.buffered_bytes(), 0);
    assert_eq!(session.queued(), 0);
    assert_eq!(session.outbound_inflight(), 0);
    assert!(session.alias_out.is_empty());
    assert!(session.last_outbound.is_none());
}

#[test]
fn invalid_size_precedes_zero_budget_without_mutation() {
    for version in VERSIONS {
        for qos in QUALITIES {
            let config = SessionConfig {
                protocol_version: version,
                max_packet_size: 1,
                max_outbound_entries: 0,
                max_outbound_bytes: 0,
                topic_alias_max: 2,
                ..SessionConfig::new(SessionRole::Client)
            };
            let mut session = Session::new(config);
            let msg = message(qos);
            assert!(session.validate_outbound(&msg).is_err());
            assert!(!session.can_accept(&msg));
            assert!(session.handle(Event::Send(msg), base()).is_empty());
            assert_untouched(&session);
        }
    }
}

#[test]
fn oversized_property_is_rejected_before_session_admission() {
    for qos in QUALITIES {
        let mut session = Session::new(SessionConfig {
            max_outbound_bytes: 0,
            ..SessionConfig::new(SessionRole::Client)
        });
        let mut msg = message(qos);
        assert!(
            msg.properties
                .insert(Property::ContentType("x".repeat(65_536)))
                .is_err()
        );
        assert!(msg.properties.is_empty());
        assert!(session.validate_outbound(&msg).is_ok());
        assert!(!session.can_accept(&msg));
        assert!(matches!(
            session.handle(Event::Send(msg), base()).as_slice(),
            [Action::Close(CloseReason::OutboundQueueFull)]
        ));
        assert_untouched(&session);
    }
}

#[test]
fn sizing_does_not_add_packet_kind_property_validation() {
    for qos in QUALITIES {
        let mut session = Session::new(SessionConfig {
            max_outbound_bytes: 0,
            ..SessionConfig::new(SessionRole::Client)
        });
        let mut msg = message(qos);
        msg.properties.insert(Property::ReceiveMaximum(1)).unwrap();
        assert!(session.validate_outbound(&msg).is_ok());
        assert!(!session.can_accept(&msg));
        assert!(matches!(
            session.handle(Event::Send(msg), base()).as_slice(),
            [Action::Close(CloseReason::OutboundQueueFull)]
        ));
        assert_untouched(&session);
    }
}

#[test]
fn valid_message_exceeding_byte_budget_closes_without_mutation() {
    for version in VERSIONS {
        for qos in QUALITIES {
            let mut session = Session::new(SessionConfig {
                protocol_version: version,
                max_outbound_bytes: 0,
                topic_alias_max: 2,
                ..SessionConfig::new(SessionRole::Client)
            });
            let msg = message(qos);
            assert!(session.validate_outbound(&msg).is_ok());
            assert!(!session.can_accept(&msg));
            assert!(matches!(
                session.handle(Event::Send(msg), base()).as_slice(),
                [Action::Close(CloseReason::OutboundQueueFull)]
            ));
            assert_untouched(&session);
        }
    }
}

#[test]
fn exact_budget_preserves_action_order_and_qos0_entry_exemption() {
    for version in VERSIONS {
        for qos in QUALITIES {
            let msg = message(qos);
            let bytes = msg.buffered_size();
            let mut session = Session::new(SessionConfig {
                protocol_version: version,
                max_outbound_entries: usize::from(qos != QoS::AtMostOnce),
                max_outbound_bytes: bytes,
                ..SessionConfig::new(SessionRole::Client)
            });
            assert!(session.can_accept(&msg));
            let actions = session.handle(Event::Send(msg), base());
            if qos == QoS::AtMostOnce {
                assert!(matches!(
                    actions.as_slice(),
                    [Action::Send(Packet::Publish(p)), Action::Notify(SessionNotice::Published {
                        packet_id: None, message
                    })] if p.packet_id.is_none() && message.topic.as_str() == "t"
                ));
                assert_eq!(session.buffered_bytes(), 0);
                assert_eq!(session.next_packet_id, 1);
            } else {
                assert!(matches!(
                    actions.as_slice(),
                    [Action::Persist(PersistRecord::Outbound(_)), Action::Send(Packet::Publish(p))]
                        if p.packet_id == Some(PacketId(1)) && p.qos == qos
                ));
                assert_eq!(session.buffered_bytes(), bytes);
                assert_eq!(session.outbound_inflight(), 1);
                assert!(!session.can_accept(&message(qos)));
            }
        }
    }
}
