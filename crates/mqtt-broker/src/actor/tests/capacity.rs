use super::*;
use futures::{SinkExt, StreamExt};
use mqtt_proto::packet::{SubRequest, Subscribe};
use mqtt_proto::{PacketId, TopicFilter, TopicName};

#[tokio::test]
async fn continuous_publication_without_acks_closes_the_bounded_subscriber()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig {
        outbound_queue: 2,
        max_outbound_entries: 2,
        ..BrokerConfig::default()
    })?;
    let mut connect = Connect::new(ProtocolVersion::V5, "no-ack");
    connect.props.insert(Property::ReceiveMaximum(1))?;
    let (mut subscriber, subscriber_task) = super::will_lifecycle::open(&shared, connect).await;
    subscriber
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("saturated/#")?,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await?;
    assert!(matches!(
        subscriber.next().await,
        Some(Ok(Packet::Suback(_)))
    ));
    let (mut publisher, publisher_task) =
        super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "producer")).await;
    for id in 1..=100 {
        publisher
            .send(Packet::Publish(
                Publish::new(
                    TopicName::new("saturated/topic")?,
                    Bytes::from_static(b"held"),
                    QoS::AtLeastOnce,
                )
                .packet_id(Some(PacketId(id))),
            ))
            .await?;
        assert!(matches!(
            publisher.next().await,
            Some(Ok(Packet::Puback(_)))
        ));
    }
    tokio::time::timeout(Duration::from_secs(1), subscriber_task).await??;
    drop(publisher);
    publisher_task.await?;
    Ok(())
}

#[tokio::test]
async fn multi_filter_subscribe_keeps_duplicate_and_cap_semantics()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig {
        max_subscriptions: 1,
        ..BrokerConfig::default()
    })?;
    let (mut peer, task) =
        super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "batch-cap")).await;
    peer.send(Packet::Subscribe(Subscribe {
        packet_id: PacketId(1),
        requests: vec![
            SubRequest {
                filter: TopicFilter::new("cap/dup")?,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            },
            SubRequest {
                filter: TopicFilter::new("cap/dup")?,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            },
            SubRequest {
                filter: TopicFilter::new("cap/other")?,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            },
        ],
        props: Properties::new(),
    }))
    .await?;
    let Some(Ok(Packet::Suback(ack))) = peer.next().await else {
        return Err("missing SUBACK".into());
    };
    let reasons: Vec<_> = ack.entries.iter().map(|entry| entry.reason).collect();
    assert_eq!(
        reasons,
        vec![
            ReasonCode::GrantedQoS1,
            ReasonCode::GrantedQoS1,
            ReasonCode::UnspecifiedError
        ]
    );
    assert_eq!(shared.router.client_filters("batch-cap"), ["cap/dup"]);
    drop(peer);
    task.await?;
    Ok(())
}
