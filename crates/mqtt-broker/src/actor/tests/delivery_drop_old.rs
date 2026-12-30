use super::*;
use crate::auth::Identity;
use crate::config::OverflowPolicy;
use crate::registry::{ConnectionHandle, DeliveryQueue};
use mqtt_proto::{Message, TopicFilter, TopicName};
use mqtt_router::{RecipientBuffers, SubscribeEntry};

#[tokio::test]
async fn routing_evicts_oldest_online_delivery_under_drop_old()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig {
        overflow_policy: OverflowPolicy::DropOld,
        ..BrokerConfig::default()
    })?;
    let (cmd_tx, _cmd_rx) = tokio::sync::mpsc::channel(1);
    let (queue, consumer) = DeliveryQueue::new(2, 4096, OverflowPolicy::DropOld);
    let handle = ConnectionHandle::new(cmd_tx, "receiver".into(), false).with_delivery_queue(queue);
    shared.registry.register("receiver", handle);
    shared.router.subscribe(SubscribeEntry {
        client_id: "receiver".into(),
        filter: TopicFilter::new("queue/#")?,
        options: SubscribeOptions::new(QoS::AtMostOnce),
        shared_group: None,
    });
    let identity = Identity {
        principal: "anonymous".into(),
        client_id: "publisher".into(),
        groups: Vec::new(),
    };
    for id in 0..3u8 {
        let message = Message::new(
            TopicName::new("queue/topic")?,
            Bytes::from(vec![id]),
            QoS::AtMostOnce,
        );
        super::super::routing::fanout(
            &shared,
            "publisher",
            &identity,
            &message,
            &mut RecipientBuffers::new(),
        )
        .await?;
    }
    let first = consumer.recv().await.ok_or("missing first")?.into_publish();
    let second = consumer
        .recv()
        .await
        .ok_or("missing second")?
        .into_publish();
    assert_eq!(first.msg.payload.as_ref(), &[1]);
    assert_eq!(second.msg.payload.as_ref(), &[2]);
    Ok(())
}
