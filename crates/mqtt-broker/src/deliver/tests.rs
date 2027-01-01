use super::*;
use bytes::Bytes;
use mqtt_proto::TopicName;
use mqtt_proto::packet::Publish;
use mqtt_proto::properties::{Properties, Property, PropertyId};

#[test]
fn from_publish_replaces_preexisting_subscription_identifiers()
-> Result<(), Box<dyn std::error::Error>> {
    let mut source = Properties::new();
    source.insert(Property::SubscriptionIdentifier(99))?;
    source.insert(Property::ContentType("text/plain".into()))?;
    let publish = Publish {
        topic: TopicName::new("deliver/live")?,
        packet_id: None,
        qos: QoS::AtLeastOnce,
        dup: false,
        retain: true,
        payload: Bytes::from_static(b"payload"),
        props: source,
    };
    let routed = RoutedPublish::from_publish(
        &publish,
        "client",
        SubscribeOptions::new(QoS::AtLeastOnce).retain_as_published(),
        vec![7],
    );
    let ids: Vec<_> = routed
        .msg
        .properties
        .all(PropertyId::SubscriptionIdentifier)
        .collect();
    assert_eq!(ids, [&Property::SubscriptionIdentifier(7)]);
    assert_eq!(
        routed.msg.properties.get(PropertyId::ContentType),
        Some(&Property::ContentType("text/plain".into()))
    );
    assert!(routed.msg.retain);
    Ok(())
}

#[test]
fn from_retained_replaces_preexisting_subscription_identifiers()
-> Result<(), Box<dyn std::error::Error>> {
    let mut source = Properties::new();
    source.insert(Property::SubscriptionIdentifier(77))?;
    source.insert(Property::ContentType("application/json".into()))?;
    let topic = TopicName::new("deliver/retained")?;
    let retained = RetainedMessage {
        topic,
        payload: Bytes::from_static(b"retained"),
        qos: 1,
        expiry_at: None,
        properties: source,
    };
    let routed = RoutedPublish::from_retained(
        &retained,
        "client",
        SubscribeOptions::new(QoS::AtLeastOnce),
        vec![8, 9],
    );
    let ids: Vec<_> = routed
        .msg
        .properties
        .all(PropertyId::SubscriptionIdentifier)
        .collect();
    assert_eq!(
        ids,
        [
            &Property::SubscriptionIdentifier(8),
            &Property::SubscriptionIdentifier(9)
        ]
    );
    assert_eq!(
        routed.msg.properties.get(PropertyId::ContentType),
        Some(&Property::ContentType("application/json".into()))
    );
    assert!(routed.is_retained_delivery);
    assert!(routed.msg.retain);
    Ok(())
}
