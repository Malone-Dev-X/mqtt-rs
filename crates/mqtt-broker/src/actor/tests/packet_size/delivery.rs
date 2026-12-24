use super::*;
use mqtt_router::SubscribeEntry;

#[test]
fn live_discard_is_per_recipient_without_success_accounting() {
    super::super::metrics::run(async |recorder| {
        let shared = default_shared(BrokerConfig::default()).unwrap();
        let mut peers = Vec::new();
        for (id, max) in [("small", 16), ("large", 128)] {
            let (mut peer, task) = open(&shared, request(id, max)).await;
            next(&mut peer).await.unwrap();
            shared.router.subscribe(SubscribeEntry {
                client_id: id.into(),
                filter: TopicFilter::new("t").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
                shared_group: None,
            });
            peers.push((peer, task));
        }
        super::super::super::routing::fanout(
            &shared,
            "sender",
            &identity(),
            &message(64),
            &mut RecipientBuffers::new(),
        )
        .await
        .unwrap();
        let (large, _) = peers.last_mut().unwrap();
        assert!(matches!(next(large).await, Some(Packet::Publish(p)) if p.payload.len() == 64));
        let (small, _) = peers.first_mut().unwrap();
        small.send(Packet::Pingreq).await.unwrap();
        assert!(matches!(next(small).await, Some(Packet::Pingresp)));
        assert_eq!(recorder.count("mqtt_packet_too_large_dropped_total"), 1);
        assert_eq!(recorder.count("mqtt_publish_sent_total"), 1);
        assert_eq!(recorder.count("mqtt_publish_acknowledged_total"), 0);
        for (peer, task) in peers {
            drop(peer);
            task.await.unwrap().unwrap();
        }
    });
}

#[tokio::test]
async fn retained_discard_keeps_storage_and_other_recipients() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    let topic = TopicName::new("t").unwrap();
    shared
        .retained
        .set(
            &topic,
            Some(RetainedMessage {
                topic: topic.clone(),
                payload: Bytes::from(vec![0; 64]),
                qos: 1,
                expiry_at: None,
                properties: Properties::new(),
            }),
        )
        .unwrap();
    for (id, max) in [("small", 16), ("large", 128)] {
        let (mut peer, task) = open(&shared, request(id, max)).await;
        next(&mut peer).await.unwrap();
        peer.send(Packet::Subscribe(mqtt_proto::Subscribe {
            packet_id: PacketId(1),
            requests: vec![mqtt_proto::SubRequest {
                filter: TopicFilter::new("t").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
        if max > 16 {
            assert!(
                matches!(next(&mut peer).await, Some(Packet::Publish(p)) if p.payload.len() == 64)
            );
        }
        assert!(matches!(next(&mut peer).await, Some(Packet::Suback(_))));
        assert!(shared.retained.get(&topic).unwrap().is_some());
        drop(peer);
        task.await.unwrap().unwrap();
    }
}
