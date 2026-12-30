use super::*;
use crate::broker_shared::shared_with_backend;
use crate::config::StoreBackend;
use crate::store::OfflineLimits;
use mqtt_session::{OutboundPhase, StoredOutbound};

#[tokio::test]
async fn size_discards_and_fitting_completion_survive_redb_restart()
-> Result<(), Box<dyn std::error::Error>> {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let path = std::env::temp_dir().join(format!("mqtt-size-{}-{unique}.redb", std::process::id()));
    let config = BrokerConfig {
        store_backend: StoreBackend::Redb(path.clone()),
        ..BrokerConfig::default()
    };
    let shared = shared_with_backend(config.clone())?;
    shared
        .sessions
        .save_session(&StoredSession::new("size", false).principal("anonymous"))?;
    for size in [64, 1] {
        assert!(shared.messages.enqueue_offline(
            "size",
            &message(size),
            None,
            OfflineLimits {
                max_entries: 10,
                max_bytes: 4096,
                drop_old: false
            },
        )?);
    }
    for (id, phase) in [
        (10, OutboundPhase::AwaitingPuback),
        (11, OutboundPhase::AwaitingPubcomp),
    ] {
        shared.messages.put_outbound_state(
            "size",
            &StoredOutbound {
                publish: Publish::new(
                    TopicName::new("t")?,
                    Bytes::from(vec![0; 64]),
                    if id == 11 {
                        QoS::ExactlyOnce
                    } else {
                        QoS::AtLeastOnce
                    },
                )
                .packet_id(Some(PacketId(id))),
                phase,
                sequence: u64::from(id),
            },
        )?;
    }
    drop(shared);

    let shared = shared_with_backend(config.clone())?;
    let mut connect = request("size", 16).clean_start(false);
    connect.props.insert(Property::SessionExpiryInterval(60))?;
    let (mut peer, task) = open(&shared, connect).await;
    assert!(matches!(next(&mut peer).await, Some(Packet::Connack(ack)) if ack.session_present));
    assert!(
        matches!(next(&mut peer).await, Some(Packet::Pubrel(r)) if r.packet_id == PacketId(11))
    );
    assert!(
        matches!(next(&mut peer).await, Some(Packet::Publish(p)) if p.payload.len() == 1 && p.packet_id == Some(PacketId(1)))
    );
    assert!(shared.messages.next_offline("size")?.is_none());
    assert_eq!(shared.messages.list_outbound_state("size")?.len(), 2);
    peer.send(Packet::Pubcomp(mqtt_proto::Pubcomp {
        packet_id: PacketId(11),
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await?;
    peer.send(Packet::Puback(mqtt_proto::Puback {
        packet_id: PacketId(1),
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await?;
    peer.send(Packet::Pingreq).await?;
    assert!(matches!(next(&mut peer).await, Some(Packet::Pingresp)));
    drop(peer);
    task.await??;
    drop(shared);

    let shared = shared_with_backend(config)?;
    assert!(shared.messages.next_offline("size")?.is_none());
    assert!(shared.messages.list_outbound_state("size")?.is_empty());
    drop(shared);
    std::fs::remove_file(path)?;
    Ok(())
}

#[tokio::test]
async fn oversized_restored_outbound_records_clear_in_one_commit()
-> Result<(), Box<dyn std::error::Error>> {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "mqtt-oversized-exchanges-{}-{unique}.redb",
        std::process::id()
    ));
    let shared = shared_with_backend(BrokerConfig {
        store_backend: StoreBackend::Redb(path.clone()),
        ..BrokerConfig::default()
    })?;
    for (id, size) in [(10, 64), (11, 64), (3, 1)] {
        shared.messages.put_outbound_state(
            "size",
            &StoredOutbound {
                publish: Publish::new(
                    TopicName::new("t")?,
                    Bytes::from(vec![0; size]),
                    QoS::AtLeastOnce,
                )
                .packet_id(Some(PacketId(id))),
                phase: OutboundPhase::AwaitingPuback,
                sequence: u64::from(id),
            },
        )?;
    }
    let store = shared
        .recovery_db()
        .cloned()
        .ok_or("redb recovery store missing")?;
    store.reset_commit_count();
    let mut session = Session::new(SessionConfig::new(SessionRole::Server).max_packet_size(16));
    super::super::super::persistence::restore_exchanges(&shared, "size", &mut session).await?;
    assert_eq!(store.commit_count(), 1);
    let remaining = shared.messages.list_outbound_state("size")?;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].publish.packet_id, Some(PacketId(3)));
    assert_eq!(session.outbound_inflight(), 1);
    drop(shared);
    let _ = std::fs::remove_file(path);
    Ok(())
}
