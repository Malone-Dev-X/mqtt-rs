use super::*;
use crate::broker_shared::shared_with_backend;
use crate::config::StoreBackend;
use crate::store::RetainedMessage;
use futures::{SinkExt, StreamExt};
use mqtt_proto::packet::{SubRequest, Subscribe, SubscribeOptions};
use mqtt_proto::{PacketId, TopicFilter, TopicName};
use tokio::time::timeout;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn temp_path(label: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "mqtt-subscribe-batch-{label}-{}-{}.redb",
        std::process::id(),
        rand::random::<u64>()
    ))
}

#[tokio::test]
async fn multi_filter_subscribe_batches_snapshot_and_retained_outbound_commits() -> TestResult {
    let path = temp_path("retained");
    let config = BrokerConfig {
        store_backend: StoreBackend::Redb(path.clone()),
        receive_maximum: 200,
        ..BrokerConfig::default()
    };
    let shared = shared_with_backend(config)?;
    let retained_count = 130usize;
    for index in 0..retained_count {
        let topic = TopicName::new(format!("retained/{index:03}"))?;
        shared.retained.set(
            &topic,
            Some(RetainedMessage::new(
                topic.clone(),
                Bytes::from_static(b"payload"),
                1,
            )),
        )?;
    }
    let mut connect = Connect::new(ProtocolVersion::V5, "retained-batch").clean_start(false);
    connect.props.insert(Property::SessionExpiryInterval(60))?;
    let (mut peer, task) = super::will_lifecycle::open(&shared, connect).await;
    let store = shared
        .recovery_db()
        .cloned()
        .ok_or("redb recovery store missing")?;
    store.reset_commit_count();
    peer.send(Packet::Subscribe(Subscribe {
        packet_id: PacketId(1),
        requests: vec![
            SubRequest {
                filter: TopicFilter::new("retained/#")?,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            },
            SubRequest {
                filter: TopicFilter::new("other/#")?,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            },
        ],
        props: Properties::new(),
    }))
    .await?;
    let mut topics = Vec::new();
    loop {
        let packet = timeout(Duration::from_secs(2), peer.next())
            .await?
            .ok_or("subscriber closed before SUBACK")??;
        match packet {
            Packet::Publish(publish) => {
                assert!(publish.retain);
                assert_eq!(publish.payload, Bytes::from_static(b"payload"));
                topics.push(publish.topic.as_str().to_owned());
            }
            Packet::Suback(ack) => {
                assert_eq!(ack.entries.len(), 2);
                break;
            }
            other => return Err(format!("unexpected packet: {other:?}").into()),
        }
    }
    let expected = (0..retained_count)
        .map(|index| format!("retained/{index:03}"))
        .collect::<Vec<_>>();
    assert_eq!(topics, expected);
    // One subscription snapshot commit plus three bounded retained-delivery batches.
    assert_eq!(store.commit_count(), 4);
    assert_eq!(
        shared.messages.list_outbound_state("retained-batch")?.len(),
        retained_count
    );
    drop(peer);
    task.await?;
    drop(shared);
    let _ = std::fs::remove_file(path);
    Ok(())
}

#[tokio::test]
async fn no_op_unsubscribe_reports_missing_without_snapshot_commit() -> TestResult {
    let path = temp_path("unsubscribe");
    let shared = shared_with_backend(BrokerConfig {
        store_backend: StoreBackend::Redb(path.clone()),
        ..BrokerConfig::default()
    })?;
    let mut connect = Connect::new(ProtocolVersion::V5, "unsub-redb").clean_start(false);
    connect.props.insert(Property::SessionExpiryInterval(60))?;
    let (mut peer, task) = super::will_lifecycle::open(&shared, connect).await;
    let store = shared
        .recovery_db()
        .cloned()
        .ok_or("redb recovery store missing")?;
    peer.send(Packet::Subscribe(Subscribe {
        packet_id: PacketId(1),
        requests: vec![
            SubRequest {
                filter: TopicFilter::new("unsub/redb/a")?,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            },
            SubRequest {
                filter: TopicFilter::new("unsub/redb/b")?,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            },
        ],
        props: Properties::new(),
    }))
    .await?;
    assert!(matches!(peer.next().await, Some(Ok(Packet::Suback(_)))));
    // Persisted snapshot order can differ from a restarted router's traversal order.
    let mut stored = shared
        .sessions
        .load_session("unsub-redb")?
        .ok_or("missing stored session")?;
    stored.subscriptions.reverse();
    shared.sessions.save_session(&stored)?;
    store.reset_commit_count();
    peer.send(Packet::Unsubscribe(mqtt_proto::Unsubscribe {
        packet_id: PacketId(2),
        filters: vec![TopicFilter::new("unsub/missing")?],
        props: Properties::new(),
    }))
    .await?;
    let Some(Ok(Packet::Unsuback(ack))) = peer.next().await else {
        return Err("missing UNSUBACK".into());
    };
    assert_eq!(
        ack.entries
            .iter()
            .map(|entry| entry.reason)
            .collect::<Vec<_>>(),
        vec![ReasonCode::NoSubscriptionExisted]
    );
    assert_eq!(store.commit_count(), 0);
    peer.send(Packet::Unsubscribe(mqtt_proto::Unsubscribe {
        packet_id: PacketId(3),
        filters: vec![
            TopicFilter::new("unsub/redb/a")?,
            TopicFilter::new("unsub/redb/b")?,
        ],
        props: Properties::new(),
    }))
    .await?;
    let Some(Ok(Packet::Unsuback(ack))) = peer.next().await else {
        return Err("missing UNSUBACK".into());
    };
    assert_eq!(
        ack.entries
            .iter()
            .map(|entry| entry.reason)
            .collect::<Vec<_>>(),
        vec![ReasonCode::Success, ReasonCode::Success]
    );
    assert_eq!(store.commit_count(), 1);
    assert!(
        shared
            .sessions
            .load_session("unsub-redb")?
            .ok_or("missing stored session")?
            .subscriptions
            .is_empty()
    );
    drop(peer);
    task.await?;
    drop(shared);
    let _ = std::fs::remove_file(path);
    Ok(())
}
