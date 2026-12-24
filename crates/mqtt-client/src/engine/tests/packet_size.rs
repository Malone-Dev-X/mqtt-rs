use super::*;
use crate::Client;
use mqtt_proto::{Connack, PacketId, Publish};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_util::codec::Framed;

async fn connected(
    max: Option<u32>,
    receive: u32,
) -> (
    Client,
    Framed<TcpStream, mqtt_codec::MqttCodec>,
    crate::EventReceiver,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = ClientConfig::new(format!("mqtt://{}", listener.local_addr().unwrap()), "size")
        .protocol_version(ProtocolVersion::V5)
        .max_packet_size(receive);
    let (client, mut events) = Client::connect(cfg).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let mut peer = Framed::new(
        stream,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
    );
    let Some(Ok(Packet::Connect(connect))) = peer.next().await else {
        panic!("CONNECT")
    };
    assert_eq!(
        connect.props.get(mqtt_proto::PropertyId::MaximumPacketSize),
        Some(&Property::MaximumPacketSize(receive))
    );
    peer.send(Packet::Connack(Connack {
        session_present: false,
        reason: ReasonCode::Success,
        props: max
            .map(Property::MaximumPacketSize)
            .into_iter()
            .chain([Property::TopicAliasMaximum(1)])
            .collect(),
    }))
    .await
    .unwrap();
    assert!(matches!(events.recv().await, Some(ClientEvent::Connected)));
    (client, peer, events)
}

#[tokio::test]
async fn oversize_commands_fail_locally_and_the_next_id_is_unchanged() {
    let (client, mut peer, mut events) = connected(Some(16), 128).await;
    for qos in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce] {
        assert!(matches!(
            client.publish("t", &[0; 32], qos, false).await,
            Err(ClientError::PacketTooLarge { max: 16, .. })
        ));
    }
    assert!(matches!(
        client
            .subscribe("a/very/long/filter", QoS::AtLeastOnce)
            .await,
        Err(ClientError::PacketTooLarge { max: 16, .. })
    ));
    assert!(matches!(
        client.unsubscribe("a/very/long/filter").await,
        Err(ClientError::PacketTooLarge { max: 16, .. })
    ));
    assert!(
        timeout(Duration::from_millis(30), events.recv())
            .await
            .is_err()
    );
    client
        .publish("t", b"ok", QoS::AtLeastOnce, false)
        .await
        .unwrap();
    assert!(
        matches!(timeout(Duration::from_secs(2), peer.next()).await.unwrap(), Some(Ok(Packet::Publish(p))) if p.packet_id == Some(PacketId(1)))
    );
    client.disconnect().await;
}

#[tokio::test]
async fn missing_peer_limit_allows_frames_larger_than_local_receive_limit() {
    let (client, mut peer, _events) = connected(None, 32).await;
    client
        .publish("t", &[0; 64], QoS::AtMostOnce, false)
        .await
        .unwrap();
    assert!(matches!(peer.next().await, Some(Ok(Packet::Publish(p))) if p.payload.len() == 64));
    client.disconnect().await;
}

#[tokio::test]
async fn normal_disconnect_reaches_a_peer_with_a_two_byte_limit() {
    let (client, mut peer, _events) = connected(Some(2), 128).await;
    client.disconnect().await;
    assert!(
        matches!(timeout(Duration::from_secs(2), peer.next()).await.unwrap(),
            Some(Ok(Packet::Disconnect(d))) if d.reason == ReasonCode::Success && d.props.is_empty())
    );
}

#[tokio::test]
async fn zero_local_limit_fails_before_transport_connect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = ClientConfig::new(format!("mqtt://{}", listener.local_addr().unwrap()), "zero")
        .max_packet_size(0);
    assert!(Client::connect(config).await.is_err());
    assert!(
        timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn alias_overhead_is_omitted_without_consuming_the_slot() {
    let (client, mut peer, _events) = connected(Some(12), 128).await;
    assert!(matches!(
        client.publish("t", &[0; 7], QoS::AtMostOnce, false).await,
        Err(ClientError::PacketTooLarge { size: 13, max: 12 })
    ));
    client
        .publish("t", &[0; 6], QoS::AtMostOnce, false)
        .await
        .unwrap();
    let Some(Ok(Packet::Publish(first))) = peer.next().await else {
        panic!("PUBLISH")
    };
    assert_eq!(first.payload.len(), 6);
    assert!(
        first
            .props
            .get(mqtt_proto::PropertyId::TopicAlias)
            .is_none()
    );
    client
        .publish("s", b"", QoS::AtMostOnce, false)
        .await
        .unwrap();
    let Some(Ok(Packet::Publish(second))) = peer.next().await else {
        panic!("PUBLISH")
    };
    assert_eq!(
        second.props.get(mqtt_proto::PropertyId::TopicAlias),
        Some(&Property::TopicAlias(1))
    );
    client.disconnect().await;
}

#[tokio::test]
async fn inbound_oversize_sends_disconnect_only_when_the_peer_limit_permits_it() {
    for max in [2, 3, 16] {
        let (client, mut peer, _events) = connected(Some(max), 32).await;
        peer.send(Packet::Publish(Publish::new(
            TopicName::new("t").unwrap(),
            bytes::Bytes::from(vec![0; 64]),
            QoS::AtMostOnce,
        )))
        .await
        .unwrap();
        let response = timeout(Duration::from_secs(2), peer.next()).await.unwrap();
        if max >= 3 {
            assert!(
                matches!(response, Some(Ok(Packet::Disconnect(d))) if d.reason == ReasonCode::PacketTooLarge)
            );
        } else {
            assert!(response.is_none());
        }
        client.disconnect().await;
    }
}
