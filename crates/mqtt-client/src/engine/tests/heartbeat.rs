use super::*;
use mqtt_proto::packet::Connack;
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_util::codec::Framed;

#[tokio::test]
async fn missing_pingresp_closes_the_connection_and_reconnects() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = ClientConfig::new(
        format!("mqtt://{}", listener.local_addr().unwrap()),
        "blackhole",
    )
    .keep_alive(1)
    .reconnect_initial(Duration::from_millis(10));
    let (client, mut events) = Client::connect(cfg).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let mut peer = Framed::new(
        stream,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V311),
    );
    assert!(matches!(peer.next().await, Some(Ok(Packet::Connect(_)))));
    peer.send(Packet::Connack(Connack {
        session_present: false,
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await
    .unwrap();
    assert!(matches!(events.recv().await, Some(ClientEvent::Connected)));
    assert!(matches!(
        timeout(Duration::from_secs(3), peer.next()).await.unwrap(),
        Some(Ok(Packet::Pingreq))
    ));
    assert!(matches!(
        timeout(Duration::from_secs(3), events.recv())
            .await
            .unwrap(),
        Some(ClientEvent::Disconnected { .. })
    ));
    let (_next, _) = timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    client.disconnect().await;
}

#[tokio::test]
async fn unsubscribe_writes_defer_ping_even_without_inbound_packets() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = ClientConfig::new(
        format!("mqtt://{}", listener.local_addr().unwrap()),
        "active-writer",
    )
    .keep_alive(2);
    let (client, mut events) = Client::connect(cfg).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let mut peer = Framed::new(
        stream,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V311),
    );
    assert!(matches!(peer.next().await, Some(Ok(Packet::Connect(_)))));
    peer.send(Packet::Connack(Connack {
        session_present: false,
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await
    .unwrap();
    assert!(matches!(events.recv().await, Some(ClientEvent::Connected)));
    let mut pending = Vec::new();
    for _ in 0..4 {
        tokio::time::sleep(Duration::from_millis(700)).await;
        let sender = client.clone();
        pending.push(tokio::spawn(async move {
            sender.unsubscribe("heartbeat/#").await
        }));
        assert!(matches!(
            timeout(Duration::from_secs(1), peer.next()).await.unwrap(),
            Some(Ok(Packet::Unsubscribe(_)))
        ));
    }
    client.disconnect().await;
    for request in pending {
        assert!(request.await.unwrap().is_err());
    }
}
