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
