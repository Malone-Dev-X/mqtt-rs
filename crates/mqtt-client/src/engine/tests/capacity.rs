use super::*;
use mqtt_proto::packet::{Connack, Publish};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_util::codec::Framed;

async fn connected(
    mut config: ClientConfig,
) -> (
    Client,
    crate::EventReceiver,
    Framed<TcpStream, mqtt_codec::MqttCodec>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    config.uri = format!("mqtt://{}", listener.local_addr().unwrap());
    let (client, mut events) = Client::connect(config.clone()).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let mut peer = Framed::new(
        stream,
        mqtt_codec::MqttCodec::with_default_limit(config.protocol_version),
    );
    assert!(matches!(peer.next().await, Some(Ok(Packet::Connect(_)))));
    let mut props = Properties::new();
    if config.protocol_version == ProtocolVersion::V5 {
        props.insert(Property::ReceiveMaximum(1)).unwrap();
    }
    peer.send(Packet::Connack(Connack {
        session_present: false,
        reason: ReasonCode::Success,
        props,
    }))
    .await
    .unwrap();
    assert!(matches!(events.recv().await, Some(ClientEvent::Connected)));
    (client, events, peer)
}

#[tokio::test]
async fn online_capacity_rejects_without_claiming_acceptance_or_reconnecting() {
    let mut config = ClientConfig::default().protocol_version(ProtocolVersion::V5);
    config.outbound_queue_max_entries = 2;
    let (client, _events, mut peer) = connected(config).await;
    for _ in 0..2 {
        client
            .publish("held", b"data".to_vec(), QoS::AtLeastOnce, false)
            .await
            .unwrap();
    }
    assert!(
        client
            .publish("held", b"overflow".to_vec(), QoS::AtLeastOnce, false)
            .await
            .is_err()
    );
    assert!(matches!(peer.next().await, Some(Ok(Packet::Publish(_)))));
    let sender = client.clone();
    let pending = tokio::spawn(async move { sender.unsubscribe("still/online").await });
    let Some(Ok(Packet::Unsubscribe(request))) = peer.next().await else {
        panic!("expected UNSUBSCRIBE on the original connection");
    };
    peer.send(Packet::Unsuback(mqtt_proto::packet::Unsuback {
        packet_id: request.packet_id,
        entries: vec![mqtt_proto::packet::UnsubackReason {
            reason: ReasonCode::Success,
        }],
        props: Properties::new(),
    }))
    .await
    .unwrap();
    pending.await.unwrap().unwrap();
    client.disconnect().await;
}

#[tokio::test]
async fn closed_event_receivers_do_not_stop_publication() {
    for dropped in [false, true] {
        let (client, mut events, mut peer) = connected(ClientConfig::default()).await;
        if dropped {
            drop(events);
        } else {
            events.close();
        }
        for _ in 0..2 {
            let result = timeout(
                Duration::from_secs(1),
                client.publish("unobserved", b"data".to_vec(), QoS::AtMostOnce, false),
            )
            .await
            .unwrap();
            assert!(matches!(result, Ok(PublishResult::Sent)), "{result:?}");
            assert!(matches!(
                timeout(Duration::from_secs(1), peer.next()).await.unwrap(),
                Some(Ok(Packet::Publish(_)))
            ));
        }
        client.disconnect().await;
    }
}

#[tokio::test]
async fn v311_disconnect_is_written_before_shutdown_completes() {
    let (client, _events, mut peer) = connected(ClientConfig::default()).await;
    client.disconnect().await;
    assert!(matches!(
        timeout(Duration::from_secs(1), peer.next()).await.unwrap(),
        Some(Ok(Packet::Disconnect(_)))
    ));
    assert!(
        timeout(Duration::from_secs(1), peer.next())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn one_free_event_slot_resumes_one_pending_delivery_and_ack() {
    let (client, mut events, mut peer) = connected(ClientConfig::default()).await;
    let publish = |id: u16| {
        Packet::Publish(
            Publish::new(
                TopicName::new("backpressure").unwrap(),
                bytes::Bytes::copy_from_slice(&id.to_be_bytes()),
                if id < 256 {
                    QoS::AtMostOnce
                } else {
                    QoS::AtLeastOnce
                },
            )
            .packet_id((id >= 256).then_some(mqtt_proto::PacketId(id))),
        )
    };
    timeout(Duration::from_secs(5), async {
        for id in 1..=258 {
            peer.send(publish(id)).await.unwrap();
        }
        // The first ACK establishes that the driver filled the final slot.
        for id in 256..=258 {
            assert!(matches!(peer.next().await, Some(Ok(Packet::Puback(ack))) if ack.packet_id.0 == id));
            assert_eq!(events.len(), 256);
            if id < 258 {
                assert!(timeout(Duration::from_millis(100), peer.next()).await.is_err());
                assert!(matches!(events.recv().await, Some(ClientEvent::Message(m)) if m.payload.as_ref() == (id-255).to_be_bytes()));
            }
        }
        for id in 3u16..=258 {
            assert!(matches!(events.recv().await, Some(ClientEvent::Message(m)) if m.payload.as_ref() == id.to_be_bytes()));
        }
        assert!(events.is_empty());
        client.disconnect().await;
    }).await.unwrap();
}

#[tokio::test]
async fn disconnect_completes_even_with_a_full_event_queue() {
    let (client, _events, mut peer) = connected(ClientConfig::default()).await;
    for _ in 0..300 {
        peer.send(Packet::Publish(Publish::new(
            TopicName::new("unread").unwrap(),
            bytes::Bytes::new(),
            QoS::AtMostOnce,
        )))
        .await
        .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        timeout(Duration::from_secs(1), client.disconnect())
            .await
            .is_ok()
    );
}
