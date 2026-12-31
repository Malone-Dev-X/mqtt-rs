use futures::SinkExt;
use mqtt_broker::{BrokerConfig, BrokerShared, default_shared};
use mqtt_proto::packet::{Puback, Pubcomp, Pubrec, Pubrel};
use mqtt_proto::{Packet, PacketId, Properties, QoS, ReasonCode};
use mqtt_session::{OutboundPhase, StoredOutbound};
use std::sync::Arc;

#[path = "persistence/disconnect.rs"]
mod disconnect;
#[path = "persistence/recovery.rs"]
mod recovery;
#[path = "persistence/retained.rs"]
mod retained;
#[path = "persistence/snapshots.rs"]
mod snapshots;
#[path = "persistence/support.rs"]
mod support;
use support::check_session_expiry_combo;
use support::{Peer, TestResult, publish, release_broker, seed};
#[cfg(feature = "redb-store")]
#[path = "persistence/redb.rs"]
mod redb;

async fn bounded_replay(shared: Arc<BrokerShared>) -> TestResult {
    seed(&shared, 6)?;
    let mut peer = Peer::connect(shared.clone(), false, true).await?;
    for id in 1..=6 {
        assert!(matches!(peer.next().await?, Packet::Publish(p)
            if p.packet_id == Some(PacketId(id)) && p.dup && p.payload.as_ref() == b"saved-data"));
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
async fn memory_replay_retains_more_records_than_connection_queue_and_window() -> TestResult {
    bounded_replay(default_shared(BrokerConfig {
        outbound_queue: 1,
        ..BrokerConfig::default()
    })?)
    .await
}

async fn finish_inbound_qos2(shared: Arc<BrokerShared>) -> TestResult {
    let mut peer = Peer::connect(shared.clone(), false, true).await?;
    for _ in 0..2 {
        peer.io
            .send(Packet::Pubrel(Pubrel {
                packet_id: PacketId(42),
                reason: ReasonCode::Success,
                props: Properties::new(),
            }))
            .await?;
        assert!(matches!(peer.next().await?, Packet::Pubcomp(p) if p.packet_id == PacketId(42)));
    }
    assert_eq!(
        shared
            .sys_messages_recv
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    assert!(shared.messages.list_inbound("saved")?.is_empty());
    assert!(
        shared
            .retained
            .get(&mqtt_proto::TopicName::new("saved/topic")?)?
            .is_some()
    );
    peer.close().await
}

#[tokio::test]
async fn memory_inbound_qos2_restores_pubrel_delivery_once() -> TestResult {
    let shared = default_shared(BrokerConfig::default())?;
    seed(&shared, 0)?;
    shared
        .messages
        .put_inbound("saved", &publish(42, QoS::ExactlyOnce)?.retain(true))?;
    finish_inbound_qos2(shared).await
}

async fn receive_pubrel(shared: Arc<BrokerShared>) -> TestResult<Peer> {
    seed(&shared, 0)?;
    shared.messages.put_outbound_state(
        "saved",
        &StoredOutbound {
            publish: publish(321, QoS::ExactlyOnce)?,
            phase: OutboundPhase::AwaitingPubrec,
            sequence: 99,
        },
    )?;
    let mut peer = Peer::connect(shared.clone(), false, true).await?;
    assert!(matches!(peer.next().await?, Packet::Publish(p) if p.packet_id == Some(PacketId(321))));
    peer.io
        .send(Packet::Pubrec(Pubrec {
            packet_id: PacketId(321),
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await?;
    assert!(matches!(peer.next().await?, Packet::Pubrel(p) if p.packet_id == PacketId(321)));
    Ok(peer)
}

async fn begin_qos2(shared: Arc<BrokerShared>) -> TestResult {
    receive_pubrel(shared.clone()).await?.close().await?;
    let pending = shared.messages.list_outbound_state("saved")?;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].phase, OutboundPhase::AwaitingPubcomp);
    assert_eq!(pending[0].sequence, 99);
    Ok(())
}

async fn finish_qos2(shared: Arc<BrokerShared>) -> TestResult {
    let mut peer = Peer::connect(shared.clone(), false, true).await?;
    assert!(matches!(peer.next().await?, Packet::Pubrel(p) if p.packet_id == PacketId(321)));
    peer.io
        .send(Packet::Pubcomp(Pubcomp {
            packet_id: PacketId(321),
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await?;
    peer.close().await?;
    assert!(shared.messages.list_outbound("saved")?.is_empty());
    Ok(())
}

#[tokio::test]
async fn memory_qos2_reconnect_replays_pubrel_with_original_id() -> TestResult {
    let shared = default_shared(BrokerConfig::default())?;
    begin_qos2(shared.clone()).await?;
    finish_qos2(shared).await
}

#[tokio::test]
async fn mqtt5_clean_start_retains_new_session_until_expiry() -> TestResult {
    let shared = default_shared(BrokerConfig::default())?;
    let mut peer = Peer::connect(shared.clone(), true, false).await?;
    peer.io
        .send(Packet::Publish(publish(88, QoS::ExactlyOnce)?))
        .await?;
    assert!(matches!(peer.next().await?, Packet::Pubrec(_)));
    peer.close().await?;
    assert!(shared.sessions.load_session("saved")?.is_some());
    assert_eq!(shared.messages.list_inbound("saved")?.len(), 1);
    let peer = Peer::connect(shared, false, true).await?;
    peer.close().await
}
