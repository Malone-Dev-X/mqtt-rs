use super::*;
use crate::config::OverflowPolicy;
use mqtt_router::SubscribeEntry;

fn subscribe(shared: &BrokerShared) {
    shared.router.subscribe(SubscribeEntry {
        client_id: "size".into(),
        filter: TopicFilter::new("t").unwrap(),
        options: SubscribeOptions::new(QoS::AtLeastOnce),
        shared_group: None,
    });
}

async fn deliver(shared: &Arc<BrokerShared>, size: usize) {
    super::super::super::routing::fanout(
        shared,
        "sender",
        &identity(),
        &message(size),
        &mut RecipientBuffers::new(),
    )
    .await
    .unwrap();
}

#[test]
fn size_discard_precedes_disconnect_overflow_for_connected_recipients() {
    super::super::metrics::run(async |recorder| {
        for persistent in [false, true] {
            let shared = default_shared(BrokerConfig {
                outbound_queue_max_bytes: 512,
                offline_queue_max_bytes: 512,
                ..BrokerConfig::default()
            })
            .unwrap();
            let mut connect = request("size", 16);
            if persistent {
                connect
                    .props
                    .insert(Property::SessionExpiryInterval(60))
                    .unwrap();
            }
            let (mut peer, task) = open(&shared, connect).await;
            next(&mut peer).await.unwrap();
            subscribe(&shared);
            deliver(&shared, 1024).await;
            peer.send(Packet::Pingreq).await.unwrap();
            assert!(matches!(next(&mut peer).await, Some(Packet::Pingresp)));
            assert!(shared.messages.next_offline("size").unwrap().is_none());
            deliver(&shared, 1).await;
            assert!(matches!(next(&mut peer).await, Some(Packet::Publish(p))
                if p.payload.len() == 1 && p.packet_id == Some(PacketId(1))));
            drop(peer);
            task.await.unwrap().unwrap();
        }
        assert_eq!(recorder.count("mqtt_packet_too_large_dropped_total"), 2);
        assert_eq!(recorder.count("mqtt_slow_consumer_disconnects"), 0);
        assert_eq!(recorder.count("mqtt_dropped_outbound_total"), 0);
        assert_eq!(recorder.count("mqtt_offline_dropped_total"), 0);
    });
}

#[tokio::test]
async fn size_discard_precedes_drop_old_eviction_for_a_connected_recipient()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig {
        receive_maximum: 1,
        offline_queue_max_entries: 1,
        overflow_policy: OverflowPolicy::DropOld,
        ..BrokerConfig::default()
    })
    .unwrap();
    let mut connect = request("size", 16);
    connect
        .props
        .insert(Property::SessionExpiryInterval(60))
        .unwrap();
    let (mut peer, task) = open(&shared, connect).await;
    next(&mut peer).await.unwrap();
    subscribe(&shared);
    deliver(&shared, 1).await;
    let Some(Packet::Publish(first)) = next(&mut peer).await else {
        return Err("expected PUBLISH".into());
    };
    deliver(&shared, 2).await;
    deliver(&shared, 64).await;
    assert_eq!(
        shared
            .messages
            .next_offline("size")
            .unwrap()
            .unwrap()
            .message
            .payload
            .len(),
        2
    );
    peer.send(Packet::Puback(mqtt_proto::Puback {
        packet_id: first.packet_id.unwrap(),
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await
    .unwrap();
    assert!(matches!(next(&mut peer).await, Some(Packet::Publish(p)) if p.payload.len() == 2));
    drop(peer);
    task.await.unwrap().unwrap();
    Ok(())
}
