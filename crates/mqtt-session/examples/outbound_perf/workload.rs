use std::hint::black_box;

use mqtt_proto::{
    Message, Packet, Properties, Property, ProtocolVersion, Puback, Pubcomp, Pubrec, QoS,
    ReasonCode, TopicName,
};
use mqtt_session::session::{Action, Event, Session, SessionConfig, SessionRole};
use mqtt_session::time::Instant;

pub(super) struct Case {
    pub(super) name: String,
    version: ProtocolVersion,
    qos: QoS,
    payload: usize,
    properties: usize,
    long_topic: bool,
    alias: bool,
    pub(super) queued: bool,
}

pub(super) fn cases() -> Vec<Case> {
    let mut cases = Vec::new();
    for (version_name, version) in [
        ("31", ProtocolVersion::V31),
        ("311", ProtocolVersion::V311),
        ("5", ProtocolVersion::V5),
    ] {
        for (qos_name, qos) in [
            ("0", QoS::AtMostOnce),
            ("1", QoS::AtLeastOnce),
            ("2", QoS::ExactlyOnce),
        ] {
            for variant in 0..4 {
                cases.push(Case {
                    name: format!("v{version_name}-q{qos_name}-variant{variant}"),
                    version,
                    qos,
                    payload: [0, 1024, 65536, 1024][variant],
                    properties: [0, 1, 16, 16][variant],
                    long_topic: variant >= 2,
                    alias: version == ProtocolVersion::V5 && variant % 2 == 1,
                    queued: variant == 3 && qos != QoS::AtMostOnce,
                });
            }
        }
    }
    cases
}

impl Case {
    pub(super) fn message(&self) -> Result<Message, Box<dyn std::error::Error>> {
        let mut msg = Message::new(
            TopicName::new(if self.long_topic {
                "long/".repeat(32) + "topic"
            } else {
                "t".into()
            })?,
            bytes::Bytes::from(vec![7; self.payload]),
            self.qos,
        );
        for _ in 0..self.properties {
            msg.properties
                .insert(Property::UserProp(mqtt_proto::UserProperty {
                    key: "key".into(),
                    value: "value".repeat(16),
                }))?;
        }
        Ok(msg)
    }

    pub(super) fn session(&self) -> Session {
        Session::new(SessionConfig {
            protocol_version: self.version,
            send_quota: 1,
            topic_alias_max: u16::from(self.alias) * 8,
            ..SessionConfig::new(SessionRole::Client)
        })
    }
}

pub(super) fn cycle(
    session: &mut Session,
    message: &Message,
    now: Instant,
    queued: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let actions = if queued {
        let mut blocker = message.clone();
        blocker.qos = QoS::AtLeastOnce;
        let first = session.handle(Event::Send(blocker), now);
        let packet_id = first
            .iter()
            .find_map(|action| match action {
                Action::Send(Packet::Publish(publish)) => publish.packet_id,
                _ => None,
            })
            .ok_or("no blocker emitted")?;
        assert!(session.handle(Event::Send(message.clone()), now).is_empty());
        assert_eq!(session.queued(), 1);
        black_box(first);
        session.handle(
            Event::Inbound(Packet::Puback(Puback {
                packet_id,
                reason: ReasonCode::Success,
                props: Properties::new(),
            })),
            now,
        )
    } else {
        session.handle(Event::Send(message.clone()), now)
    };
    complete(session, message, actions, now)
}

fn complete(
    session: &mut Session,
    message: &Message,
    actions: Vec<Action>,
    now: Instant,
) -> Result<(), Box<dyn std::error::Error>> {
    let publish = actions
        .iter()
        .find_map(|action| match action {
            Action::Send(Packet::Publish(publish)) => Some(publish),
            _ => None,
        })
        .ok_or("no publication emitted")?;
    assert_eq!(publish.topic, message.topic);
    assert_eq!(publish.payload, message.payload);
    assert_eq!(publish.qos, message.qos);
    if message.qos != QoS::AtMostOnce {
        let persist = actions
            .iter()
            .position(|action| {
                matches!(
                    action,
                    Action::Persist(mqtt_session::session::PersistRecord::Outbound(_))
                )
            })
            .ok_or("missing persistence")?;
        let send = actions
            .iter()
            .position(|action| matches!(action, Action::Send(Packet::Publish(_))))
            .ok_or("missing send")?;
        assert!(persist < send);
    }
    if let Some(packet_id) = publish.packet_id {
        let packet = if message.qos == QoS::AtLeastOnce {
            Packet::Puback(Puback {
                packet_id,
                reason: ReasonCode::Success,
                props: Properties::new(),
            })
        } else {
            Packet::Pubrec(Pubrec {
                packet_id,
                reason: ReasonCode::Success,
                props: Properties::new(),
            })
        };
        let ack = session.handle(Event::Inbound(packet), now);
        if message.qos == QoS::ExactlyOnce {
            assert!(
                ack.iter()
                    .any(|action| matches!(action, Action::Send(Packet::Pubrel(_))))
            );
            black_box(session.handle(
                Event::Inbound(Packet::Pubcomp(Pubcomp {
                    packet_id,
                    reason: ReasonCode::Success,
                    props: Properties::new(),
                })),
                now,
            ));
        }
        black_box(ack);
    }
    black_box(actions);
    Ok(())
}
