use super::*;
use mqtt_proto::{Suback, SubackEntry, SubscribeOptions, Unsuback, UnsubackReason};

#[tokio::test]
async fn only_restore_acknowledged_subscriptions_on_missing_session() {
    let (_dir, listener, cfg) = fixture().await;
    let (client, mut peer, _events) = start(&listener, &cfg, false).await;
    let other = client.clone();
    let task = tokio::spawn(async move {
        other
            .subscribe_with_options(
                "saved/#",
                SubscribeOptions::new(QoS::AtLeastOnce)
                    .no_local()
                    .subscription_id(42),
            )
            .await
    });
    let Packet::Subscribe(original) = next_packet(&mut peer).await else {
        panic!()
    };
    let ack = |packet_id| {
        Packet::Suback(Suback {
            packet_id,
            entries: vec![SubackEntry {
                reason: ReasonCode::GrantedQoS1,
            }],
            props: Properties::new(),
        })
    };
    peer.send(ack(original.packet_id)).await.unwrap();
    task.await.unwrap().unwrap();
    client.disconnect().await;
    let (client, mut peer, _events) = start(&listener, &cfg, true).await;
    client
        .publish("marker", b"", QoS::AtMostOnce, false)
        .await
        .unwrap();
    assert!(matches!(next_packet(&mut peer).await, Packet::Publish(_)));
    client.disconnect().await;
    let (client, mut peer, _events) = start(&listener, &cfg, false).await;
    let Packet::Subscribe(restored) = next_packet(&mut peer).await else {
        panic!()
    };
    assert_eq!(restored.requests[0].filter.as_str(), "saved/#");
    assert!(restored.requests[0].options.no_local);
    assert!(matches!(
        restored
            .props
            .get(mqtt_proto::PropertyId::SubscriptionIdentifier),
        Some(Property::SubscriptionIdentifier(42))
    ));
    peer.send(ack(restored.packet_id)).await.unwrap();
    let other = client.clone();
    let task = tokio::spawn(async move { other.unsubscribe("saved/#").await });
    let Packet::Unsubscribe(unsub) = next_packet(&mut peer).await else {
        panic!()
    };
    peer.send(Packet::Unsuback(Unsuback {
        packet_id: unsub.packet_id,
        entries: vec![UnsubackReason {
            reason: ReasonCode::Success,
        }],
        props: Properties::new(),
    }))
    .await
    .unwrap();
    task.await.unwrap().unwrap();
    client.disconnect().await;
    let (client, mut peer, _events) = start(&listener, &cfg, false).await;
    client
        .publish("marker", b"", QoS::AtMostOnce, false)
        .await
        .unwrap();
    assert!(matches!(next_packet(&mut peer).await, Packet::Publish(_)));
    client.disconnect().await;
}
