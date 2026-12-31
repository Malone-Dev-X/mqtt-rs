use super::*;

#[tokio::test]
async fn clean_start_and_session_expiry_matrix_matches_redb_state() -> TestResult {
    for clean_start in [false, true] {
        for expiry in [None, Some(0), Some(60), Some(u32::MAX)] {
            let file = DatabaseFile::new();
            let shared = file.shared()?;
            check_session_expiry_combo(shared.clone(), clean_start, expiry).await?;
            release_broker(shared).await;
        }
    }
    Ok(())
}

pub(super) struct DatabaseFile(std::path::PathBuf);
impl DatabaseFile {
    pub(super) fn new() -> Self {
        Self(std::env::temp_dir().join(format!(
            "mqtt-persistence-{}-{}.redb",
            std::process::id(),
            rand::random::<u64>()
        )))
    }
    pub(super) fn shared(&self) -> TestResult<Arc<BrokerShared>> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let result = mqtt_broker::shared_with_backend(BrokerConfig {
                store_backend: mqtt_broker::StoreBackend::Redb(self.0.clone()),
                outbound_queue: 1,
                ..BrokerConfig::default()
            });
            match result {
                Ok(shared) => return Ok(shared),
                // An aborted connection task can leave a blocking store closure
                // still dropping its redb handle; retry until that release lands.
                Err(_) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
}
impl Drop for DatabaseFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[test]
fn reopened_database_preserves_handshake_phase_and_sequence() -> TestResult {
    let file = DatabaseFile::new();
    {
        let shared = file.shared()?;
        shared.messages.put_outbound_state(
            "saved",
            &StoredOutbound {
                publish: publish(9, QoS::ExactlyOnce)?,
                phase: OutboundPhase::AwaitingPubcomp,
                sequence: 70000,
            },
        )?;
    }
    let shared = file.shared()?;
    let pending = shared.messages.list_outbound_state("saved")?;
    assert_eq!(pending[0].phase, OutboundPhase::AwaitingPubcomp);
    assert_eq!(pending[0].sequence, 70000);
    Ok(())
}

#[tokio::test]
async fn reopened_database_replays_original_pubrel_stage() -> TestResult {
    let file = DatabaseFile::new();
    begin_qos2(file.shared()?).await?;
    finish_qos2(file.shared()?).await
}

#[test]
fn reopened_database_lists_outbound_by_original_sequence() -> TestResult {
    let file = DatabaseFile::new();
    {
        let shared = file.shared()?;
        shared.messages.put_outbound_state(
            "saved",
            &StoredOutbound {
                publish: publish(2, QoS::AtLeastOnce)?,
                phase: OutboundPhase::AwaitingPuback,
                sequence: 900,
            },
        )?;
        shared.messages.put_outbound_state(
            "saved",
            &StoredOutbound {
                publish: publish(9, QoS::AtLeastOnce)?,
                phase: OutboundPhase::AwaitingPuback,
                sequence: 100,
            },
        )?;
    }
    let shared = file.shared()?;
    let pending = shared.messages.list_outbound_state("saved")?;
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[0].sequence, 100);
    assert_eq!(pending[0].publish.packet_id, Some(PacketId(9)));
    assert_eq!(pending[1].sequence, 900);
    assert_eq!(pending[1].publish.packet_id, Some(PacketId(2)));
    Ok(())
}

#[tokio::test]
async fn reopened_database_restores_inbound_qos2_without_duplicate_delivery() -> TestResult {
    let file = DatabaseFile::new();
    {
        let shared = file.shared()?;
        seed(&shared, 0)?;
        shared
            .messages
            .put_inbound("saved", &publish(42, QoS::ExactlyOnce)?.retain(true))?;
    }
    finish_inbound_qos2(file.shared()?).await
}

#[tokio::test]
async fn pubrel_survives_connection_abort_before_disconnect_snapshot() -> TestResult {
    let file = DatabaseFile::new();
    let shared = file.shared()?;
    receive_pubrel(shared.clone()).await?.crash().await?;
    release_broker(shared).await;
    finish_qos2(file.shared()?).await?;
    let shared = file.shared()?;
    assert!(shared.messages.list_outbound_state("saved")?.is_empty());
    Ok(())
}

#[tokio::test]
async fn pubrec_survives_connection_abort_before_disconnect_snapshot() -> TestResult {
    let file = DatabaseFile::new();
    let shared = file.shared()?;
    let mut peer = Peer::connect(shared.clone(), true, false).await?;
    peer.io
        .send(Packet::Publish(publish(42, QoS::ExactlyOnce)?.retain(true)))
        .await?;
    assert!(matches!(peer.next().await?, Packet::Pubrec(p)
        if p.packet_id == PacketId(42) && p.reason == ReasonCode::Success));
    peer.crash().await?;
    release_broker(shared).await;

    let shared = file.shared()?;
    let topic = mqtt_proto::TopicName::new("saved/topic")?;
    assert!(shared.retained.get(&topic)?.is_none());
    finish_inbound_qos2(shared).await?;
    assert!(file.shared()?.messages.list_inbound("saved")?.is_empty());
    Ok(())
}

#[tokio::test]
async fn reopened_database_replays_all_qos1_records_with_window_one() -> TestResult {
    let file = DatabaseFile::new();
    {
        let shared = file.shared()?;
        seed(&shared, 6)?;
    }
    let shared = file.shared()?;
    let mut peer = Peer::connect(shared.clone(), false, true).await?;
    for id in 1..=6 {
        assert!(
            matches!(peer.next().await?, Packet::Publish(p) if p.packet_id == Some(PacketId(id)) && p.dup)
        );
        peer.io
            .send(Packet::Puback(Puback {
                packet_id: PacketId(id),
                reason: ReasonCode::Success,
                props: Properties::new(),
            }))
            .await?;
    }
    peer.close().await?;
    assert!(shared.messages.list_outbound("saved")?.is_empty());
    Ok(())
}

#[tokio::test]
async fn clean_start_commits_new_session_metadata_before_exchange_recovery() -> TestResult {
    use mqtt_proto::packet::{SubRequest, Subscribe, SubscribeOptions};
    let file = DatabaseFile::new();
    let packet_id;
    {
        let shared = file.shared()?;
        let mut peer = Peer::connect(shared.clone(), true, false).await?;
        peer.io
            .send(Packet::Subscribe(Subscribe {
                packet_id: PacketId(7),
                requests: vec![SubRequest {
                    filter: mqtt_proto::TopicFilter::new("saved/topic")?,
                    options: SubscribeOptions::new(QoS::AtLeastOnce),
                }],
                props: Properties::new(),
            }))
            .await?;
        assert!(matches!(peer.next().await?, Packet::Suback(_)));
        peer.io
            .send(Packet::Publish(publish(88, QoS::AtLeastOnce)?))
            .await?;
        let mut outbound = None;
        for _ in 0..2 {
            if let Packet::Publish(message) = peer.next().await? {
                outbound = message.packet_id;
            }
        }
        packet_id = outbound.ok_or("outbound publication missing")?;
        peer.crash().await?;
        assert_eq!(shared.messages.list_outbound("saved")?.len(), 1);
        release_broker(shared).await;
    }
    let shared = file.shared()?;
    assert!(
        shared.sessions.load_session("saved")?.is_some(),
        "clean start must persist metadata for the new retained session"
    );
    let mut peer = Peer::connect(shared.clone(), false, true).await?;
    assert!(
        matches!(peer.next().await?, Packet::Publish(p) if p.packet_id == Some(packet_id) && p.dup && p.payload.as_ref() == b"saved-data")
    );
    peer.io
        .send(Packet::Puback(Puback {
            packet_id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await?;
    peer.close().await?;
    assert!(shared.messages.list_outbound("saved")?.is_empty());
    Ok(())
}
