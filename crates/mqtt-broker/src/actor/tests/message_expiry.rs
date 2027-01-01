use super::*;
use crate::auth::Identity;
use crate::config::OverflowPolicy;
use crate::registry::{ConnectionHandle, DeliveryQueue};
use mqtt_proto::{Message, TopicFilter, TopicName};
use mqtt_router::{RecipientBuffers, SubscribeEntry};

fn identity(client_id: &str) -> Identity {
    Identity {
        principal: "anonymous".into(),
        client_id: client_id.into(),
        groups: Vec::new(),
    }
}

#[tokio::test]
async fn zero_message_expiry_expires_retained_and_offline_immediately()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig::default())?;
    shared
        .sessions
        .save_session(&StoredSession::new("offline", false).principal("anonymous"))?;
    shared.router.subscribe(SubscribeEntry {
        client_id: "offline".into(),
        filter: TopicFilter::new("expiry/#")?,
        options: SubscribeOptions::new(QoS::AtLeastOnce),
        shared_group: None,
    });
    let topic = TopicName::new("expiry/zero")?;
    let mut properties = Properties::new();
    properties.insert(Property::MessageExpiryInterval(0))?;
    let message = Message::new(
        topic.clone(),
        Bytes::from_static(b"expired"),
        QoS::AtLeastOnce,
    )
    .retain(true)
    .properties(properties);
    super::super::routing::fanout(
        &shared,
        "publisher",
        &identity("publisher"),
        &message,
        &mut RecipientBuffers::new(),
    )
    .await?;

    assert!(shared.retained.get(&topic)?.is_none());
    assert!(shared.messages.next_offline("offline")?.is_none());
    let counts = sweep_once(&shared, Instant::now()).await?;
    assert_eq!(counts.retained_msgs, 0);
    assert_eq!(counts.offline_msgs, 0);
    Ok(())
}

#[tokio::test]
async fn zero_expiry_message_does_not_evict_queued_offline_delivery()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig {
        offline_queue_max_entries: 1,
        overflow_policy: OverflowPolicy::DropOld,
        ..BrokerConfig::default()
    })?;
    shared
        .sessions
        .save_session(&StoredSession::new("offline", false).principal("anonymous"))?;
    shared.router.subscribe(SubscribeEntry {
        client_id: "offline".into(),
        filter: TopicFilter::new("expiry/#")?,
        options: SubscribeOptions::new(QoS::AtLeastOnce),
        shared_group: None,
    });
    let old = Message::new(
        TopicName::new("expiry/old")?,
        Bytes::from_static(b"old"),
        QoS::AtLeastOnce,
    );
    assert!(shared.messages.enqueue_offline(
        "offline",
        &old,
        None,
        crate::store::OfflineLimits {
            max_entries: 1,
            max_bytes: 4096,
            drop_old: true,
        },
    )?);
    let mut properties = Properties::new();
    properties.insert(Property::MessageExpiryInterval(0))?;
    let expired = Message::new(
        TopicName::new("expiry/new")?,
        Bytes::from_static(b"expired"),
        QoS::AtLeastOnce,
    )
    .properties(properties);
    super::super::routing::fanout(
        &shared,
        "publisher",
        &identity("publisher"),
        &expired,
        &mut RecipientBuffers::new(),
    )
    .await?;

    let queued = shared
        .messages
        .next_offline("offline")?
        .ok_or("valid queued delivery was evicted by an expired publish")?;
    assert_eq!(queued.message.payload, Bytes::from_static(b"old"));
    Ok(())
}

#[tokio::test]
async fn zero_expiry_retained_publish_deletes_without_consuming_quota()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig {
        retained_max_entries: 1,
        retained_max_bytes: 0,
        ..BrokerConfig::default()
    })?;
    let existing = TopicName::new("expiry/existing")?;
    shared.retained.set(
        &existing,
        Some(crate::store::RetainedMessage::new(
            existing.clone(),
            Bytes::from_static(b"old"),
            1,
        )),
    )?;
    let other = TopicName::new("expiry/other")?;
    let mut properties = Properties::new();
    properties.insert(Property::MessageExpiryInterval(0))?;
    let message = Message::new(
        other.clone(),
        Bytes::from_static(b"expired"),
        QoS::AtLeastOnce,
    )
    .retain(true)
    .properties(properties.clone());

    // A full retained budget must not refuse an immediately expiring retained publish.
    super::super::routing::fanout(
        &shared,
        "publisher",
        &identity("publisher"),
        &message,
        &mut RecipientBuffers::new(),
    )
    .await?;
    assert!(shared.retained.get(&other)?.is_none());
    assert!(shared.retained.get(&existing)?.is_some());

    // Publishing zero-expiry retention on an existing topic clears the retained value.
    let replacement = Message::new(
        existing.clone(),
        Bytes::from_static(b"gone"),
        QoS::AtLeastOnce,
    )
    .retain(true)
    .properties(properties);
    super::super::routing::fanout(
        &shared,
        "publisher",
        &identity("publisher"),
        &replacement,
        &mut RecipientBuffers::new(),
    )
    .await?;
    assert!(shared.retained.get(&existing)?.is_none());
    Ok(())
}

#[tokio::test]
async fn queued_live_delivery_carries_and_decrements_message_expiry()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig::default())?;
    let (cmd_tx, _cmd_rx) = tokio::sync::mpsc::channel(1);
    let (queue, consumer) = DeliveryQueue::new(4, 4096, OverflowPolicy::Disconnect);
    let handle = ConnectionHandle::new(cmd_tx, "receiver".into(), false).with_delivery_queue(queue);
    shared.registry.register("receiver", handle);
    shared.router.subscribe(SubscribeEntry {
        client_id: "receiver".into(),
        filter: TopicFilter::new("expiry/live")?,
        options: SubscribeOptions::new(QoS::AtMostOnce),
        shared_group: None,
    });
    let mut properties = Properties::new();
    properties.insert(Property::MessageExpiryInterval(30))?;
    let message = Message::new(
        TopicName::new("expiry/live")?,
        Bytes::from_static(b"queued"),
        QoS::AtMostOnce,
    )
    .properties(properties);
    super::super::routing::fanout(
        &shared,
        "publisher",
        &identity("publisher"),
        &message,
        &mut RecipientBuffers::new(),
    )
    .await?;

    let queued = consumer.recv().await.ok_or("missing queued delivery")?;
    let expiry = queued.expiry.ok_or("missing queued expiry")?;
    let publish = queued.into_publish_at(expiry - Duration::from_secs(20));
    assert_eq!(
        publish
            .msg
            .properties
            .get(mqtt_proto::PropertyId::MessageExpiryInterval),
        Some(&Property::MessageExpiryInterval(20))
    );
    Ok(())
}

#[test]
fn remaining_expiry_rounds_partial_seconds_up() -> Result<(), Box<dyn std::error::Error>> {
    let mut properties = Properties::new();
    properties.insert(Property::MessageExpiryInterval(30))?;
    let now = Instant::now();
    let remaining = super::super::offline::remaining_properties(
        &properties,
        Some(now + Duration::from_millis(1500)),
        now + Duration::from_millis(1000),
    );
    assert_eq!(
        remaining.get(mqtt_proto::PropertyId::MessageExpiryInterval),
        Some(&Property::MessageExpiryInterval(1))
    );
    let immediate = super::super::offline::remaining_properties(
        &properties,
        Some(now + Duration::from_secs(30)),
        now,
    );
    assert_eq!(
        immediate.get(mqtt_proto::PropertyId::MessageExpiryInterval),
        Some(&Property::MessageExpiryInterval(30))
    );
    let expired = super::super::offline::remaining_properties(
        &properties,
        Some(now),
        now + Duration::from_secs(1),
    );
    assert_eq!(
        expired.get(mqtt_proto::PropertyId::MessageExpiryInterval),
        Some(&Property::MessageExpiryInterval(0))
    );
    Ok(())
}
