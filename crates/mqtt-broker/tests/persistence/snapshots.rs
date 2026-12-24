use super::*;
use mqtt_broker::StoredSession;
#[cfg(feature = "redb-store")]
use mqtt_proto::packet::Unsubscribe;
use mqtt_proto::packet::{SubRequest, Subscribe, SubscribeOptions};
use mqtt_proto::{Property, TopicFilter};

#[test]
fn unsupported_legacy_queue_prevents_silent_recovery_loss() -> TestResult {
    let shared = default_shared(BrokerConfig::default())?;
    let mut stored = StoredSession::new("legacy", false).principal("anonymous");
    stored.queued_outbound.push(publish(1, QoS::AtLeastOnce)?);
    shared.sessions.save_session(&stored)?;
    let result = BrokerShared::builder(BrokerConfig::default())
        .router(shared.router.clone())
        .sessions(shared.sessions.clone())
        .build();
    assert!(result.is_err(), "legacy queue requires explicit migration");
    assert_eq!(
        shared
            .sessions
            .load_session("legacy")?
            .ok_or("session missing")?
            .queued_outbound
            .len(),
        1
    );
    Ok(())
}

#[tokio::test]
async fn subscription_snapshot_contains_all_options_before_acknowledgment() -> TestResult {
    let shared = default_shared(BrokerConfig::default())?;
    let mut peer = Peer::connect(shared.clone(), true, false).await?;
    let options = SubscribeOptions {
        qos: QoS::ExactlyOnce,
        no_local: false,
        retain_as_published: true,
        retain_handling: 2,
        subscription_id: Some(37),
    };
    let filter = TopicFilter::new("$share/work//saved/+")?;
    peer.io
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: filter.clone(),
                options,
            }],
            props: [Property::SubscriptionIdentifier(37)].into_iter().collect(),
        }))
        .await?;
    assert!(matches!(peer.next().await?, Packet::Suback(_)));
    let stored = shared
        .sessions
        .load_session("saved")?
        .ok_or("session missing")?;
    assert_eq!(stored.subscriptions.len(), 1);
    assert_eq!(stored.subscriptions[0].filter, filter);
    assert_eq!(stored.subscriptions[0].options, options);
    peer.close().await
}

#[cfg(feature = "redb-store")]
#[tokio::test]
async fn unsubscribe_ack_survives_crash_without_disconnect_snapshot() -> TestResult {
    let file = super::redb::DatabaseFile::new();
    {
        let shared = file.shared()?;
        let mut peer = Peer::connect(shared.clone(), true, false).await?;
        peer.io
            .send(Packet::Subscribe(Subscribe {
                packet_id: PacketId(1),
                requests: vec![SubRequest {
                    filter: TopicFilter::new("/saved/+")?,
                    options: SubscribeOptions::new(QoS::AtLeastOnce),
                }],
                props: Properties::new(),
            }))
            .await?;
        assert!(matches!(peer.next().await?, Packet::Suback(_)));
        peer.crash().await?;
        release_broker(shared).await;
    }
    {
        let shared = file.shared()?;
        assert_eq!(shared.router.client_filters("saved"), ["/saved/+"]);
        let mut peer = Peer::connect(shared.clone(), false, true).await?;
        peer.io
            .send(Packet::Unsubscribe(Unsubscribe {
                packet_id: PacketId(2),
                filters: vec![TopicFilter::new("/saved/+")?],
                props: Properties::new(),
            }))
            .await?;
        assert!(matches!(peer.next().await?, Packet::Unsuback(_)));
        peer.crash().await?;
        release_broker(shared).await;
    }
    let shared = file.shared()?;
    assert!(shared.router.client_filters("saved").is_empty());
    let stored = shared
        .sessions
        .load_session("saved")?
        .ok_or("session missing")?;
    assert!(stored.subscriptions.is_empty());
    Ok(())
}
