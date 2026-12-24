//! CodSpeed CPU benchmarks for outbound preflight and complete send/ACK cycles.

use std::sync::OnceLock;

use mqtt_proto::{
    Message, Packet, Properties, Property, ProtocolVersion, Puback, Pubcomp, Pubrec, QoS,
    ReasonCode, TopicName,
};
use mqtt_session::session::{Action, Event, PersistRecord, Session, SessionConfig, SessionRole};
use mqtt_session::time::Instant;

fn benchmark_now() -> Instant {
    // std Instant has no public epoch constructor; capture one shared anchor before timing.
    // All events use this same instant, so relative time remains zero inside measured closures.
    static NOW: OnceLock<Instant> = OnceLock::new();
    *NOW.get_or_init(Instant::now)
}

fn is_queued(qos: QoS, variant: u8) -> bool {
    variant == 3 && qos != QoS::AtMostOnce
}

fn make_message(qos: QoS, variant: u8) -> Result<Message, Box<dyn std::error::Error>> {
    let payload_bytes = if variant == 2 { 65_536 } else { 1024 };
    let topic = if variant >= 2 {
        "long/".repeat(32) + "topic"
    } else {
        "t".into()
    };
    let mut message = Message::new(
        TopicName::new(topic)?,
        bytes::Bytes::from(vec![7; payload_bytes]),
        qos,
    );
    let property_count = if variant == 2 || variant == 3 { 16 } else { 0 };
    for _ in 0..property_count {
        message
            .properties
            .insert(Property::UserProp(mqtt_proto::UserProperty {
                key: "key".into(),
                value: "value".repeat(16),
            }))?;
    }
    Ok(message)
}

fn make_session(version: ProtocolVersion, variant: u8) -> Session {
    let alias = version == ProtocolVersion::V5 && variant == 3;
    Session::new(SessionConfig {
        protocol_version: version,
        send_quota: 1,
        topic_alias_max: u16::from(alias) * 8,
        ..SessionConfig::new(SessionRole::Client)
    })
}

fn fixture(
    version: ProtocolVersion,
    qos: QoS,
    variant: u8,
) -> Result<(Session, Message), Box<dyn std::error::Error>> {
    Ok((make_session(version, variant), make_message(qos, variant)?))
}

fn run_cycle(
    session: &mut Session,
    message: &Message,
    now: Instant,
    queued: bool,
) -> Result<usize, &'static str> {
    let mut processed = 0;
    let actions = if queued {
        let mut blocker = message.clone();
        blocker.qos = QoS::AtLeastOnce;
        let first = session.handle(Event::Send(blocker), now);
        processed += first.len();
        let packet_id = first
            .iter()
            .find_map(|action| match action {
                Action::Send(Packet::Publish(publish)) => publish.packet_id,
                _ => None,
            })
            .ok_or("no blocker emitted")?;
        if !session.handle(Event::Send(message.clone()), now).is_empty() {
            return Err("queued publication emitted actions");
        }
        if session.queued() != 1 {
            return Err("publication was not queued");
        }
        divan::black_box(first);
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
    processed += complete(session, message, actions, now)?;
    if session.queued() != 0 || session.outbound_inflight() != 0 || session.buffered_bytes() != 0 {
        return Err("cycle left buffered outbound state");
    }
    Ok(processed)
}

fn complete(
    session: &mut Session,
    message: &Message,
    actions: Vec<Action>,
    now: Instant,
) -> Result<usize, &'static str> {
    let publish = actions
        .iter()
        .find_map(|action| match action {
            Action::Send(Packet::Publish(publish)) => Some(publish),
            _ => None,
        })
        .ok_or("no publication emitted")?;
    if publish.topic != message.topic
        || publish.payload != message.payload
        || publish.qos != message.qos
    {
        return Err("publication mismatch");
    }
    if message.qos != QoS::AtMostOnce {
        let persist = actions
            .iter()
            .position(|action| matches!(action, Action::Persist(PersistRecord::Outbound(_))))
            .ok_or("missing persistence")?;
        let send = actions
            .iter()
            .position(|action| matches!(action, Action::Send(Packet::Publish(_))))
            .ok_or("missing send")?;
        if persist >= send {
            return Err("persistence must precede send");
        }
    }
    let mut processed = actions.len();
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
        processed += ack.len();
        if message.qos == QoS::ExactlyOnce {
            if !ack
                .iter()
                .any(|action| matches!(action, Action::Send(Packet::Pubrel(_))))
            {
                return Err("QoS 2 did not emit PUBREL");
            }
            let pubcomp = session.handle(
                Event::Inbound(Packet::Pubcomp(Pubcomp {
                    packet_id,
                    reason: ReasonCode::Success,
                    props: Properties::new(),
                })),
                now,
            );
            processed += pubcomp.len();
            divan::black_box(pubcomp);
        }
        divan::black_box(ack);
    }
    divan::black_box(actions);
    Ok(processed)
}

macro_rules! session_case {
    ($module:ident, $version:expr, $qos:expr, $variant:literal) => {
        mod $module {
            use super::*;

            #[divan::bench]
            fn validate_outbound(bencher: divan::Bencher) {
                bencher
                    .with_inputs(|| match fixture($version, $qos, $variant) {
                        Ok(value) => value,
                        Err(_) => std::process::exit(2),
                    })
                    .bench_refs(|(session, message)| {
                        if session
                            .validate_outbound(divan::black_box(&*message))
                            .is_err()
                        {
                            std::process::exit(2);
                        }
                        divan::black_box(true)
                    });
            }

            #[divan::bench]
            fn can_accept(bencher: divan::Bencher) {
                bencher
                    .with_inputs(|| match fixture($version, $qos, $variant) {
                        Ok(value) => value,
                        Err(_) => std::process::exit(2),
                    })
                    .bench_refs(|(session, message)| {
                        let accepted = session.can_accept(divan::black_box(&*message));
                        if !accepted {
                            std::process::exit(2);
                        }
                        divan::black_box(accepted)
                    });
            }

            #[divan::bench]
            fn cycle(bencher: divan::Bencher) {
                let now = benchmark_now();
                bencher
                    .with_inputs(|| match fixture($version, $qos, $variant) {
                        Ok(value) => value,
                        Err(_) => std::process::exit(2),
                    })
                    .bench_refs(|(session, message)| {
                        let processed = match run_cycle(
                            session,
                            divan::black_box(&*message),
                            now,
                            is_queued($qos, $variant),
                        ) {
                            Ok(processed) => processed,
                            Err(_) => std::process::exit(2),
                        };
                        divan::black_box(processed)
                    });
            }
        }
    };
}

session_case!(v31_q0_variant2, ProtocolVersion::V31, QoS::AtMostOnce, 2);
session_case!(v31_q0_variant3, ProtocolVersion::V31, QoS::AtMostOnce, 3);
session_case!(v31_q1_variant2, ProtocolVersion::V31, QoS::AtLeastOnce, 2);
session_case!(v31_q1_variant3, ProtocolVersion::V31, QoS::AtLeastOnce, 3);
session_case!(v31_q2_variant2, ProtocolVersion::V31, QoS::ExactlyOnce, 2);
session_case!(v31_q2_variant3, ProtocolVersion::V31, QoS::ExactlyOnce, 3);
session_case!(v311_q0_variant2, ProtocolVersion::V311, QoS::AtMostOnce, 2);
session_case!(v311_q0_variant3, ProtocolVersion::V311, QoS::AtMostOnce, 3);
session_case!(v311_q1_variant2, ProtocolVersion::V311, QoS::AtLeastOnce, 2);
session_case!(v311_q1_variant3, ProtocolVersion::V311, QoS::AtLeastOnce, 3);
session_case!(v311_q2_variant2, ProtocolVersion::V311, QoS::ExactlyOnce, 2);
session_case!(v311_q2_variant3, ProtocolVersion::V311, QoS::ExactlyOnce, 3);
session_case!(v5_q0_variant2, ProtocolVersion::V5, QoS::AtMostOnce, 2);
session_case!(v5_q0_variant3, ProtocolVersion::V5, QoS::AtMostOnce, 3);
session_case!(v5_q1_variant2, ProtocolVersion::V5, QoS::AtLeastOnce, 2);
session_case!(v5_q1_variant3, ProtocolVersion::V5, QoS::AtLeastOnce, 3);
session_case!(v5_q2_variant2, ProtocolVersion::V5, QoS::ExactlyOnce, 2);
session_case!(v5_q2_variant3, ProtocolVersion::V5, QoS::ExactlyOnce, 3);

fn main() {
    divan::main();
}
