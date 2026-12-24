use super::*;
use crate::actor::will::dispatch::dispatch_once;

#[tokio::test(start_paused = true)]
async fn repeated_hints_obey_receive_maximum_and_clean_start_discards_old_ownership()
-> Result<(), Box<dyn std::error::Error>> {
    let db = Database::new();
    let shared = db.broker();
    let mut connect = request(true, 60, None);
    connect.client_id = "online".into();
    connect.props.insert(Property::ReceiveMaximum(1)).unwrap();
    let (mut peer, task) = open(&shared, connect.clone()).await;
    let generation = shared.registry.get("online").unwrap().generation;
    let mut offline = StoredSession::new("offline", false).principal("anonymous");
    offline.generation = 87;
    shared.sessions.save_session(&offline).unwrap();
    for (id, generation) in [("online", generation), ("offline", 87)] {
        shared.router.subscribe_with_generation(
            mqtt_router::SubscribeEntry {
                client_id: id.into(),
                filter: mqtt_proto::TopicFilter::new("state/#").unwrap(),
                options: mqtt_proto::SubscribeOptions::new(QoS::AtLeastOnce),
                shared_group: None,
            },
            generation,
        );
    }
    for payload in [b"first".as_slice(), b"second", b""] {
        let mut owner = request(true, 60, Some(2));
        let will = owner.will.as_mut().unwrap();
        will.qos = QoS::AtLeastOnce;
        will.payload = Bytes::copy_from_slice(payload);
        let (publisher, publisher_task) = open(&shared, owner).await;
        drop(publisher);
        publisher_task.await.unwrap();
        advance(3).await;
        for _ in 0..2 {
            dispatch_once(&shared, &mut None).await.unwrap();
        }
        tokio::task::yield_now().await;
        super::super::settle(&shared).await;
    }
    super::super::settle(&shared).await;
    let store = shared.recovery_db().unwrap();
    assert_eq!(store.notification_batch(None, 128).unwrap().len(), 2);
    assert!(retained(&shared).is_none());
    assert_eq!(
        shared.messages.list_outbound_state("online").unwrap().len(),
        1
    );
    assert_eq!(
        shared
            .messages
            .next_offline("online")
            .unwrap()
            .unwrap()
            .message
            .payload,
        b"second"[..]
    );
    let Some(Ok(Packet::Publish(first))) =
        tokio::time::timeout(Duration::from_secs(1), peer.next()).await?
    else {
        return Err("missing first Will".into());
    };
    assert_eq!(first.payload, b"first"[..]);
    peer.send(Packet::Puback(mqtt_proto::Puback {
        packet_id: first.packet_id.unwrap(),
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await
    .unwrap();
    assert!(
        matches!(tokio::time::timeout(Duration::from_secs(1), peer.next()).await, Ok(Some(Ok(Packet::Publish(p)))) if p.payload == b"second"[..])
    );
    drop(peer);
    task.await.unwrap();
    super::super::settle(&shared).await;
    let (replacement, replacement_task) = open(&shared, connect).await;
    assert_ne!(
        shared.registry.get("online").unwrap().generation,
        generation
    );
    assert!(
        shared
            .messages
            .list_outbound_state("online")
            .unwrap()
            .is_empty()
    );
    assert!(shared.messages.next_offline("online").unwrap().is_none());
    let rows = store.notification_batch(None, 128).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.client_id, "offline");
    for payload in [b"first".as_slice(), b"second", b""] {
        let item = shared.messages.next_offline("offline").unwrap().unwrap();
        assert_eq!(item.message.payload, payload);
        shared
            .messages
            .promote_offline("offline", item.sequence, None)
            .unwrap();
    }
    assert!(store.notification_batch(None, 128).unwrap().is_empty());
    drop(replacement);
    replacement_task.await.unwrap();
    Ok(())
}
