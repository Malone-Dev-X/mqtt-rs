use super::*;
use mqtt_proto::packet::{Connack, Publish};
use mqtt_proto::properties::{Properties, Property};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_util::codec::Framed;

type Peer = Framed<TcpStream, mqtt_codec::MqttCodec>;

async fn connected(
    mut config: ClientConfig,
    props: Properties,
) -> (Client, Peer, crate::EventReceiver) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    config.uri = format!("mqtt://{}", listener.local_addr().unwrap());
    let (client, mut events) = Client::connect(config).await.unwrap();
    let (stream, _) = timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut peer = Framed::new(
        stream,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
    );
    assert!(matches!(
        timeout(Duration::from_secs(2), peer.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Packet::Connect(_)
    ));
    peer.send(Packet::Connack(Connack {
        session_present: false,
        reason: ReasonCode::Success,
        props,
    }))
    .await
    .unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap(),
        Some(ClientEvent::Connected)
    ));
    (client, peer, events)
}

async fn expect_disconnect(peer: &mut Peer, reason: ReasonCode) {
    match timeout(Duration::from_secs(2), peer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Disconnect(disconnect) => assert_eq!(disconnect.reason, reason),
        other => panic!("expected DISCONNECT {reason:?}, got {other:?}"),
    }
}

#[tokio::test]
async fn malformed_inbound_frame_sends_disconnect_malformed_packet() {
    let cfg = ClientConfig::new("mqtt://placeholder", "malformed-inbound")
        .protocol_version(ProtocolVersion::V5);
    let (_client, mut peer, _events) = connected(cfg, Properties::new()).await;
    peer.get_mut().write_all(&[0x00, 0x00]).await.unwrap();
    expect_disconnect(&mut peer, ReasonCode::MalformedPacket).await;
}

#[tokio::test]
async fn session_protocol_error_sends_disconnect_protocol_error() {
    let cfg = ClientConfig::new("mqtt://placeholder", "protocol-inbound")
        .protocol_version(ProtocolVersion::V5);
    let (_client, mut peer, _events) = connected(cfg, Properties::new()).await;
    peer.send(Packet::Pingreq).await.unwrap();
    expect_disconnect(&mut peer, ReasonCode::ProtocolError).await;
}

#[tokio::test]
async fn topic_alias_invalid_sends_disconnect_topic_alias_invalid() {
    let cfg = ClientConfig::new("mqtt://placeholder", "alias-inbound")
        .protocol_version(ProtocolVersion::V5)
        .topic_alias_max(Some(4));
    let (_client, mut peer, _events) = connected(cfg, Properties::new()).await;
    peer.send(Packet::Publish(
        Publish::new(
            TopicName::new("alias/inbound").unwrap(),
            bytes::Bytes::from_static(b"x"),
            QoS::AtMostOnce,
        )
        .props([Property::TopicAlias(5)].into_iter().collect()),
    ))
    .await
    .unwrap();
    expect_disconnect(&mut peer, ReasonCode::TopicAliasInvalid).await;
}
