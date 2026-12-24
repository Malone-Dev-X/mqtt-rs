use super::*;
use mqtt_proto::packet::Pubrec;

#[test]
fn qos2_pubrec_persists_the_new_phase_before_sending_pubrel() {
    let mut session = Session::new(SessionConfig::new(SessionRole::Client));
    let now = base();
    session.handle(
        Event::Send(Message::new(
            TopicName::new("persist/out").unwrap(),
            bytes::Bytes::from_static(b"outbound"),
            QoS::ExactlyOnce,
        )),
        now,
    );
    let actions = session.handle(
        Event::Inbound(Packet::Pubrec(Pubrec {
            packet_id: PacketId(1),
            reason: ReasonCode::Success,
            props: Properties::new(),
        })),
        now,
    );
    let persisted = actions.iter().position(|a| matches!(a, Action::Persist(_)));
    let sent = actions
        .iter()
        .position(|a| matches!(a, Action::Send(Packet::Pubrel(_))));
    assert!(persisted.is_some(), "the PUBREL phase must be persisted");
    assert!(sent.is_some());
    assert!(persisted < sent, "persist the phase before sending PUBREL");
    assert!(actions.iter().any(|a| matches!(a,
        Action::Persist(PersistRecord::Outbound(state))
            if state.phase == crate::session::OutboundPhase::AwaitingPubcomp
                && state.publish.payload.as_ref() == b"outbound"
    )));
}

#[test]
fn qos1_inbound_clears_storage_after_sending_puback() {
    let mut session = Session::new(SessionConfig::new(SessionRole::Server));
    let actions = session.handle(
        Event::Inbound(Packet::Publish(
            Publish::new(
                TopicName::new("persist/in").unwrap(),
                bytes::Bytes::from_static(b"inbound"),
                QoS::AtLeastOnce,
            )
            .packet_id(Some(PacketId(7))),
        )),
        base(),
    );
    let sent = actions
        .iter()
        .position(|a| matches!(a, Action::Send(Packet::Puback(_))))
        .unwrap();
    assert!(
        actions[sent + 1..]
            .iter()
            .any(|a| matches!(a, Action::Persist(_))),
        "acknowledged inbound QoS 1 must not remain stored"
    );
}

#[test]
fn cleared_inbound_exchange_admits_a_reused_packet_id_fresh() {
    let mut session = Session::new(SessionConfig::new(SessionRole::Server));
    let publish = Publish::new(
        TopicName::new("persist/in").unwrap(),
        bytes::Bytes::from_static(b"qos2"),
        QoS::ExactlyOnce,
    )
    .packet_id(Some(PacketId(7)))
    .retain(true);
    session.handle(Event::Inbound(Packet::Publish(publish.clone())), base());
    // Broker-side quota rejection clears the pending exchange (actions.rs does this).
    session.clear_inbound_exchange(PacketId(7));
    // A new PUBLISH reusing the ID is a fresh admission, not the duplicate branch.
    let mut replaced = publish.clone();
    replaced.payload = bytes::Bytes::from_static(b"replaced");
    let actions = session.handle(Event::Inbound(Packet::Publish(replaced)), base());
    assert!(
        actions
            .iter()
            .any(|a| matches!(a, Action::Persist(PersistRecord::Inbound(PacketId(7), _)))),
        "reused packet ID must start a new pending exchange"
    );
}
