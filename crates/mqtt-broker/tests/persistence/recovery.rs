use super::*;
use mqtt_proto::packet::{SubRequest, Subscribe, SubscribeOptions};
use mqtt_proto::{Property, TopicFilter, TopicName};

async fn subscribe(peer: &mut Peer, filter: &str, options: SubscribeOptions) -> TestResult {
    let props = options
        .subscription_id
        .map(Property::SubscriptionIdentifier)
        .into_iter()
        .collect();
    peer.io
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(7),
            requests: vec![SubRequest {
                filter: TopicFilter::new(filter)?,
                options,
            }],
            props,
        }))
        .await?;
    assert!(matches!(peer.next().await?, Packet::Suback(_)));
    Ok(())
}

#[tokio::test]
async fn reconnect_preserves_subscription_qos_and_no_local() -> TestResult {
    let shared = default_shared(BrokerConfig::default())?;
    let mut peer = Peer::connect(shared.clone(), true, false).await?;
    subscribe(
        &mut peer,
        "saved/topic",
        SubscribeOptions::new(QoS::AtLeastOnce).no_local(),
    )
    .await?;
    peer.close().await?;
    let mut peer = Peer::connect(shared.clone(), false, true).await?;
    peer.io
        .send(Packet::Publish(publish(12, QoS::AtLeastOnce)?))
        .await?;
    assert!(
        matches!(peer.next().await?, Packet::Puback(_)),
        "No Local must survive reconnect"
    );
    let routes = shared.router.recipients(&TopicName::new("saved/topic")?);
    assert_eq!(routes[0].options.qos, QoS::AtLeastOnce);
    assert!(routes[0].options.no_local);
    peer.close().await
}

#[cfg(feature = "redb-store")]
#[tokio::test]
async fn reopened_session_and_retained_expiry_remain_expired() -> TestResult {
    use mqtt_broker::store::{RetainedMessage, StoredSession};
    use std::time::{Duration, Instant};
    let file = super::redb::DatabaseFile::new();
    let past = Instant::now() - Duration::from_secs(1);
    {
        let shared = file.shared()?;
        shared.sessions.save_session(
            &StoredSession::new("saved", false)
                .principal("anonymous")
                .expiry_at(Some(past)),
        )?;
        let topic = TopicName::new("expired")?;
        shared.retained.set(
            &topic,
            Some(
                RetainedMessage::new(topic.clone(), bytes::Bytes::from_static(b"old"), 1)
                    .expiry_at(Some(past)),
            ),
        )?;
    }
    let shared = file.shared()?;
    let counts = mqtt_broker::sweep_once(&shared, Instant::now()).await?;
    assert_eq!(counts.sessions, 1);
    assert_eq!(counts.retained_msgs, 1);
    Ok(())
}

#[tokio::test]
async fn offline_replay_exceeds_connection_queue_without_loss() -> TestResult {
    let shared = default_shared(BrokerConfig {
        outbound_queue: 1,
        ..BrokerConfig::default()
    })?;
    seed(&shared, 0)?;
    let mut peer = Peer::connect(shared.clone(), false, true).await?;
    subscribe(
        &mut peer,
        "saved/topic",
        SubscribeOptions::new(QoS::AtLeastOnce),
    )
    .await?;
    peer.close().await?;
    let mut sender = Peer::connect_as(shared.clone(), "sender", true, false).await?;
    for id in 1..=6 {
        let mut message = publish(id, QoS::AtLeastOnce)?;
        message.payload = bytes::Bytes::copy_from_slice(&[id as u8]);
        sender.io.send(Packet::Publish(message)).await?;
        assert!(matches!(sender.next().await?, Packet::Puback(_)));
    }
    sender.close().await?;
    let mut peer = Peer::connect(shared, false, true).await?;
    for id in 1..=6 {
        let Packet::Publish(publish) = peer.next().await? else {
            return Err("replay publication missing".into());
        };
        assert_eq!(publish.payload.as_ref(), &[id]);
        peer.io
            .send(Packet::Puback(Puback {
                packet_id: publish.packet_id.ok_or("QoS 1 lost")?,
                reason: ReasonCode::Success,
                props: Properties::new(),
            }))
            .await?;
    }
    peer.close().await
}

#[cfg(feature = "redb-store")]
#[tokio::test]
async fn offline_arrivals_after_restart_are_durable_before_publisher_ack() -> TestResult {
    let file = super::redb::DatabaseFile::new();
    {
        let shared = file.shared()?;
        let mut peer = Peer::connect(shared, true, false).await?;
        let mut options = SubscribeOptions::new(QoS::AtLeastOnce).retain_as_published();
        options.subscription_id = Some(42);
        subscribe(&mut peer, "/saved/+", options).await?;
        peer.close().await?;
    }
    {
        let shared = file.shared()?;
        let mut sender = Peer::connect_as(shared, "sender", true, false).await?;
        let mut message = publish(9, QoS::AtLeastOnce)?;
        message.topic = TopicName::new("/saved/topic")?;
        message.retain = true;
        message
            .props
            .insert(Property::ContentType("text/plain".into()))?;
        sender.io.send(Packet::Publish(message)).await?;
        assert!(matches!(sender.next().await?, Packet::Puback(_)));
        sender.close().await?;
    }
    let shared = file.shared()?;
    let mut peer = Peer::connect(shared, false, true).await?;
    let Packet::Publish(message) = peer.next().await? else {
        return Err("offline arrival lost".into());
    };
    assert_eq!(message.topic.as_str(), "/saved/topic");
    assert_eq!(message.qos, QoS::AtLeastOnce);
    assert!(message.retain);
    assert_eq!(
        message.props.get(mqtt_proto::PropertyId::ContentType),
        Some(&Property::ContentType("text/plain".into()))
    );
    assert_eq!(
        message
            .props
            .get(mqtt_proto::PropertyId::SubscriptionIdentifier),
        Some(&Property::SubscriptionIdentifier(42))
    );
    peer.close().await
}
