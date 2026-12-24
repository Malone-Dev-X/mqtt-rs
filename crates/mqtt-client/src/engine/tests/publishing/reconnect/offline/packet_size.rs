use super::*;

#[tokio::test]
async fn smaller_peer_limit_preserves_offline_fifo_until_a_compatible_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = ClientConfig::new(
        format!("mqtt://{}", listener.local_addr().unwrap()),
        "offline-size",
    )
    .protocol_version(ProtocolVersion::V5)
    .clean_start(false);
    let (client, mut events) = Client::connect(cfg).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    drop(stream);
    for payload in [vec![1; 64], vec![2]] {
        assert_eq!(
            client
                .publish("t", payload, QoS::AtLeastOnce, false)
                .await
                .unwrap(),
            PublishResult::QueuedOffline
        );
    }
    let (stream, _) = listener.accept().await.unwrap();
    let mut peer = Framed::new(
        stream,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
    );
    next_packet(&mut peer).await;
    peer.send(Packet::Connack(Connack {
        session_present: false,
        reason: ReasonCode::Success,
        props: [Property::MaximumPacketSize(16)].into_iter().collect(),
    }))
    .await
    .unwrap();
    next_connected(&mut events).await;
    assert!(
        timeout(Duration::from_millis(50), peer.next())
            .await
            .is_err()
    );
    drop(peer);
    let mut peer = accept(&listener, false, 2).await;
    next_connected(&mut events).await;
    for expected in [vec![1; 64], vec![2]] {
        let Packet::Publish(p) = next_packet(&mut peer).await else {
            panic!("PUBLISH missing")
        };
        assert_eq!(p.payload.as_ref(), expected);
    }
    client.disconnect().await;
}
