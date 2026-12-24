use super::*;
use mqtt_broker::store::RetainedMessage;
use mqtt_proto::packet::{SubRequest, Subscribe, SubscribeOptions};
use mqtt_proto::{Property, PropertyId, TopicFilter, TopicName};

async fn retained_delivery(shared: Arc<BrokerShared>) -> TestResult {
    let topic = TopicName::new("saved/retained")?;
    let mut properties = Properties::new();
    properties.insert(Property::ContentType("application/octet-stream".into()))?;
    shared.retained.set(
        &topic,
        Some(
            RetainedMessage::new(topic.clone(), bytes::Bytes::from_static(b"retained"), 1)
                .properties(properties),
        ),
    )?;
    let mut peer = Peer::connect(shared.clone(), true, false).await?;
    let options = SubscribeOptions::new(QoS::AtLeastOnce);
    let props = [Property::SubscriptionIdentifier(19)].into_iter().collect();
    peer.io
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("saved/retained")?,
                options,
            }],
            props,
        }))
        .await?;
    let mut publication = None;
    for _ in 0..2 {
        match peer.next().await? {
            Packet::Publish(message) => publication = Some(message),
            Packet::Suback(_) => {}
            packet => return Err(format!("unexpected retained response: {packet:?}").into()),
        }
    }
    let publication = publication.ok_or("retained publication missing")?;
    assert!(
        publication.retain,
        "initial retained delivery must set RETAIN regardless of RAP"
    );
    assert_eq!(
        publication.props.get(PropertyId::ContentType),
        Some(&Property::ContentType("application/octet-stream".into()))
    );
    assert_eq!(
        publication.props.get(PropertyId::SubscriptionIdentifier),
        Some(&Property::SubscriptionIdentifier(19))
    );
    let pending = shared.messages.list_outbound_state("saved")?;
    assert_eq!(
        pending.len(),
        1,
        "retained delivery must persist before reaching the wire"
    );
    assert_eq!(pending[0].publish.packet_id, publication.packet_id);
    peer.close().await?;
    let mut peer = Peer::connect(shared, false, true).await?;
    assert!(
        matches!(peer.next().await?, Packet::Publish(message) if message.dup && message.retain
        && message.packet_id == publication.packet_id && message.payload.as_ref() == b"retained")
    );
    peer.close().await
}

#[tokio::test]
async fn retained_delivery_preserves_flags_properties_and_durable_exchange() -> TestResult {
    retained_delivery(default_shared(BrokerConfig::default())?).await
}
