use super::*;
use mqtt_proto::packet::{Puback, Pubrel};
use mqtt_proto::{Message, PacketId, TopicName};
use mqtt_session::session::PersistRecord;

fn save_actions(shared: &Arc<BrokerShared>, actions: Vec<Action>) {
    for action in actions {
        if let Action::Persist(record) = action {
            persist(shared, "duplex", record).unwrap();
        }
    }
}

fn duplex_session() -> (Arc<BrokerShared>, Session) {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    let mut session = Session::new(SessionConfig::new(SessionRole::Server));
    let now = Instant::now();
    save_actions(
        &shared,
        session.handle(
            Event::Send(Message::new(
                TopicName::new("duplex/out").unwrap(),
                Bytes::from_static(b"outbound"),
                QoS::AtLeastOnce,
            )),
            now,
        ),
    );
    save_actions(
        &shared,
        session.handle(
            Event::Inbound(Packet::Publish(
                Publish::new(
                    TopicName::new("duplex/in").unwrap(),
                    Bytes::from_static(b"inbound"),
                    QoS::ExactlyOnce,
                )
                .packet_id(Some(PacketId(1))),
            )),
            now,
        ),
    );
    assert_eq!(shared.messages.list_inbound("duplex").unwrap().len(), 1);
    assert_eq!(shared.messages.list_outbound("duplex").unwrap().len(), 1);
    (shared, session)
}

#[test]
fn outbound_ack_keeps_inbound_storage_with_the_same_packet_id() {
    let (shared, mut session) = duplex_session();
    save_actions(
        &shared,
        session.handle(
            Event::Inbound(Packet::Puback(Puback {
                packet_id: PacketId(1),
                reason: ReasonCode::Success,
                props: Properties::new(),
            })),
            Instant::now(),
        ),
    );
    assert!(shared.messages.list_outbound("duplex").unwrap().is_empty());
    let pending = shared.messages.list_inbound("duplex").unwrap();
    assert_eq!(pending.len(), 1, "outbound ACK erased inbound QoS 2 state");
    assert_eq!(pending[0].payload.as_ref(), b"inbound");
}

#[test]
fn inbound_pubrel_keeps_outbound_storage_with_the_same_packet_id() {
    let (shared, mut session) = duplex_session();
    save_actions(
        &shared,
        session.handle(
            Event::Inbound(Packet::Pubrel(Pubrel {
                packet_id: PacketId(1),
                reason: ReasonCode::Success,
                props: Properties::new(),
            })),
            Instant::now(),
        ),
    );
    assert!(shared.messages.list_inbound("duplex").unwrap().is_empty());
    let pending = shared.messages.list_outbound("duplex").unwrap();
    assert_eq!(
        pending.len(),
        1,
        "inbound PUBREL erased outbound QoS 1 state"
    );
    assert_eq!(pending[0].payload.as_ref(), b"outbound");
}

#[tokio::test]
async fn completed_inbound_packet_id_can_be_reused_after_restoration() {
    let (shared, mut session) = duplex_session();
    let release = || {
        Event::Inbound(Packet::Pubrel(Pubrel {
            packet_id: PacketId(1),
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
    };
    save_actions(&shared, session.handle(release(), Instant::now()));
    let mut restored = Session::new(SessionConfig::new(SessionRole::Server));
    super::super::persistence::restore_exchanges(&shared, "duplex", &mut restored)
        .await
        .unwrap();
    let publish = Publish::new(
        TopicName::new("duplex/new").unwrap(),
        Bytes::from_static(b"new"),
        QoS::ExactlyOnce,
    )
    .packet_id(Some(PacketId(1)));
    save_actions(
        &shared,
        restored.handle(Event::Inbound(Packet::Publish(publish)), Instant::now()),
    );
    let actions = restored.handle(release(), Instant::now());
    assert!(
        actions
            .iter()
            .any(|a| matches!(a, Action::Deliver(m) if m.payload.as_ref() == b"new"))
    );
    let clear = actions
        .iter()
        .position(|a| matches!(a, Action::Persist(PersistRecord::ClearInbound(_))))
        .unwrap();
    let ack = actions
        .iter()
        .position(|a| matches!(a, Action::Send(Packet::Pubcomp(_))))
        .unwrap();
    assert!(
        clear < ack,
        "reused packet ID acknowledged before durable completion"
    );
}
