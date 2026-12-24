use super::*;
use mqtt_proto::{PacketId, TopicName};
use mqtt_session::session::{OutboundPhase, StoredOutbound};

fn seeded() -> Arc<BrokerShared> {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    let publish = Publish::new(
        TopicName::new("pending").unwrap(),
        Bytes::from_static(b"x"),
        QoS::ExactlyOnce,
    )
    .packet_id(Some(PacketId(9)));
    shared
        .messages
        .put_outbound_state(
            "saved",
            &StoredOutbound {
                publish: publish.clone(),
                phase: OutboundPhase::AwaitingPubcomp,
                sequence: 10,
            },
        )
        .unwrap();
    shared.messages.put_inbound("saved", &publish).unwrap();
    shared
        .sessions
        .save_session(&StoredSession::new("saved", false))
        .unwrap();
    shared
}

fn assert_cleared(shared: &BrokerShared) {
    assert!(shared.messages.list_inbound("saved").unwrap().is_empty());
    assert!(shared.messages.list_outbound("saved").unwrap().is_empty());
}

#[test]
fn memory_store_keeps_pubrel_stage_and_send_order() {
    let shared = seeded();
    let records = shared.messages.list_outbound_state("saved").unwrap();
    assert_eq!(records[0].phase, OutboundPhase::AwaitingPubcomp);
    assert_eq!(records[0].sequence, 10);
}

#[tokio::test]
async fn clean_connect_discards_both_directions() {
    let shared = seeded();
    let connect = Connect::new(ProtocolVersion::V5, "saved");
    assert!(
        !resolve_session(&shared, "saved", true, ProtocolVersion::V5, &connect)
            .await
            .unwrap()
    );
    assert_cleared(&shared);
}

#[tokio::test]
async fn expired_connect_discards_both_directions() {
    let shared = seeded();
    shared
        .sessions
        .save_session(
            &StoredSession::new("saved", false)
                .expiry_at(Some(Instant::now() - Duration::from_secs(1))),
        )
        .unwrap();
    let connect = Connect::new(ProtocolVersion::V5, "saved");
    assert!(
        !resolve_session(&shared, "saved", false, ProtocolVersion::V5, &connect)
            .await
            .unwrap()
    );
    assert_cleared(&shared);
}

#[tokio::test]
async fn expiry_sweep_discards_both_directions() {
    let shared = seeded();
    shared
        .sessions
        .save_session(
            &StoredSession::new("saved", false)
                .expiry_at(Some(Instant::now() - Duration::from_secs(1))),
        )
        .unwrap();
    sweep_once(&shared, Instant::now()).await.unwrap();
    assert_cleared(&shared);
}

#[cfg(feature = "redb-store")]
#[tokio::test]
async fn destroy_without_a_session_row_still_clears_exchanges_in_redb() {
    let path = std::env::temp_dir().join(format!("mqtt-clean-destroy-{}.redb", std::process::id()));
    let shared = crate::shared_with_backend(BrokerConfig {
        store_backend: crate::StoreBackend::Redb(path.clone()),
        ..BrokerConfig::default()
    })
    .unwrap();
    let publish = Publish::new(
        TopicName::new("pending").unwrap(),
        Bytes::from_static(b"x"),
        QoS::ExactlyOnce,
    )
    .packet_id(Some(PacketId(9)));
    shared.messages.put_inbound("clean", &publish).unwrap();
    shared
        .messages
        .put_outbound_state(
            "clean",
            &StoredOutbound {
                publish,
                phase: OutboundPhase::AwaitingPubcomp,
                sequence: 1,
            },
        )
        .unwrap();
    // A clean connection has exchanges but no SESSIONS row.
    assert!(shared.sessions.load_session("clean").unwrap().is_none());
    assert!(shared.recovery_db().is_some());
    crate::actor::ownership::destroy(&shared, "clean")
        .await
        .unwrap();
    assert!(shared.messages.list_inbound("clean").unwrap().is_empty());
    assert!(shared.messages.list_outbound("clean").unwrap().is_empty());
    drop(shared);
    std::fs::remove_file(path).unwrap();
}
