use super::*;

#[test]
fn online_ticks_never_retransmit_exchanges_but_reconnect_does() {
    let now = base();
    for role in [SessionRole::Client, SessionRole::Server] {
        for phase in 0..3 {
            let mut session = Session::new(SessionConfig::new(role));
            let qos = if phase == 0 {
                QoS::AtLeastOnce
            } else {
                QoS::ExactlyOnce
            };
            session.handle(
                Event::Send(Message::new(
                    TopicName::new("t").unwrap(),
                    bytes::Bytes::from_static(b"x"),
                    qos,
                )),
                now,
            );
            if phase == 2 {
                session.handle(
                    Event::Inbound(Packet::Pubrec(mqtt_proto::packet::Pubrec {
                        packet_id: PacketId(1),
                        reason: ReasonCode::Success,
                        props: Properties::new(),
                    })),
                    now,
                );
            }
            assert!(
                session
                    .handle(Event::Tick, now + Duration::from_secs(60))
                    .is_empty(),
                "online retransmission: role={role:?}, phase={phase}"
            );
            assert_eq!(session.outbound_inflight(), 1);
            let replay = session.handle(Event::Reconnect, now + Duration::from_secs(61));
            assert!(replay.iter().any(|a| match a {
                Action::Send(Packet::Pubrel(p)) => phase == 2 && p.packet_id == PacketId(1),
                Action::Send(Packet::Publish(p)) =>
                    phase != 2 && p.dup && p.packet_id == Some(PacketId(1)),
                _ => false,
            }));
        }
    }
}

fn heartbeat(now: Instant) -> Session {
    let mut session =
        Session::new(SessionConfig::new(SessionRole::Client).keep_alive(Duration::from_secs(10)));
    session.handle(Event::Reconnect, now);
    session
}

#[test]
fn unanswered_ping_closes_even_while_other_packets_arrive() {
    let now = base();
    let mut session = heartbeat(now);
    assert!(
        session
            .handle(Event::Tick, now + Duration::from_secs(10))
            .iter()
            .any(|a| matches!(a, Action::Send(Packet::Pingreq)))
    );
    session.handle(
        Event::Inbound(Packet::Publish(Publish::new(
            TopicName::new("t").unwrap(),
            bytes::Bytes::new(),
            QoS::AtMostOnce,
        ))),
        now + Duration::from_secs(19),
    );
    assert!(
        session
            .handle(Event::Tick, now + Duration::from_secs(20))
            .iter()
            .any(|a| matches!(a, Action::Close(CloseReason::KeepAliveTimeout)))
    );
}

#[test]
fn pingresp_and_reconnect_reset_the_pending_ping_deadline() {
    let now = base();
    let mut session = heartbeat(now);
    session.handle(Event::Tick, now + Duration::from_secs(10));
    session.handle(
        Event::Inbound(Packet::Pingresp),
        now + Duration::from_secs(15),
    );
    assert!(
        session
            .handle(Event::Tick, now + Duration::from_secs(20))
            .iter()
            .any(|a| matches!(a, Action::Send(Packet::Pingreq)))
    );
    session.handle(Event::Reconnect, now + Duration::from_secs(29));
    assert!(
        session
            .handle(Event::Tick, now + Duration::from_secs(30))
            .is_empty()
    );
}

#[test]
fn inbound_only_traffic_does_not_postpone_the_ping() {
    let now = base();
    let mut session =
        Session::new(SessionConfig::new(SessionRole::Client).keep_alive(Duration::from_secs(10)));
    for offset in [5, 9] {
        session.handle(
            Event::Inbound(Packet::Publish(Publish::new(
                TopicName::new("t").unwrap(),
                bytes::Bytes::new(),
                QoS::AtMostOnce,
            ))),
            now + Duration::from_secs(offset),
        );
    }
    // The first activity (t=5) anchors the window; the inbound at t=9 does not move it.
    session.handle(
        Event::Inbound(Packet::Publish(Publish::new(
            TopicName::new("t").unwrap(),
            bytes::Bytes::new(),
            QoS::AtMostOnce,
        ))),
        now + Duration::from_secs(15),
    );
    assert!(
        session
            .handle(Event::Tick, now + Duration::from_secs(15))
            .iter()
            .any(|a| matches!(a, Action::Send(Packet::Pingreq)))
    );
}

#[test]
fn outgoing_activity_defers_ping_but_incoming_traffic_does_not() {
    let now = base();
    let mut session = heartbeat(now);
    session.handle(
        Event::Send(Message::new(
            TopicName::new("t").unwrap(),
            bytes::Bytes::new(),
            QoS::AtMostOnce,
        )),
        now + Duration::from_secs(9),
    );
    assert!(
        session
            .handle(Event::Tick, now + Duration::from_secs(10))
            .is_empty()
    );
    session.handle(
        Event::Inbound(Packet::Publish(Publish::new(
            TopicName::new("t").unwrap(),
            bytes::Bytes::new(),
            QoS::AtMostOnce,
        ))),
        now + Duration::from_secs(18),
    );
    assert!(
        session
            .handle(Event::Tick, now + Duration::from_secs(19))
            .iter()
            .any(|a| matches!(a, Action::Send(Packet::Pingreq)))
    );
}
