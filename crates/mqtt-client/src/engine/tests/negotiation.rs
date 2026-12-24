use super::*;
use mqtt_proto::packet::{Connack, Publish};
use mqtt_proto::properties::PropertyId;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_util::codec::Framed;

async fn negotiated(
    mut config: ClientConfig,
    props: Properties,
) -> (Connection, Framed<TcpStream, mqtt_codec::MqttCodec>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    config.uri = format!("mqtt://{}", listener.local_addr().unwrap());
    let version = config.protocol_version;
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut peer = Framed::new(stream, mqtt_codec::MqttCodec::with_default_limit(version));
        assert!(matches!(peer.next().await, Some(Ok(Packet::Connect(_)))));
        peer.send(Packet::Connack(Connack {
            session_present: false,
            reason: ReasonCode::Success,
            props,
        }))
        .await
        .unwrap();
        peer
    });
    let (connection, _) = connect_once(&config, &mut None).await.unwrap();
    (connection, server.await.unwrap())
}

#[tokio::test]
async fn connack_server_keep_alive_overrides_the_client_interval_including_zero() {
    for (local, server, ping) in [(60, Some(1), true), (1, Some(0), false), (1, None, true)] {
        let props = server.map(Property::ServerKeepAlive).into_iter().collect();
        let config = ClientConfig::default()
            .protocol_version(ProtocolVersion::V5)
            .keep_alive(local);
        let (mut connection, _peer) = negotiated(config, props).await;
        let actions = connection.session.handle(
            Event::Tick,
            std::time::Instant::now() + Duration::from_secs(2),
        );
        assert_eq!(
            actions
                .iter()
                .any(|action| matches!(action, Action::Send(Packet::Pingreq))),
            ping
        );
    }
}

#[tokio::test]
async fn configured_packet_limit_rejects_oversized_inbound_frames() {
    for version in [
        ProtocolVersion::V31,
        ProtocolVersion::V311,
        ProtocolVersion::V5,
    ] {
        let config = ClientConfig::default()
            .protocol_version(version)
            .max_packet_size(32);
        let (mut connection, mut peer) = negotiated(config, Properties::new()).await;
        peer.send(Packet::Publish(Publish::new(
            TopicName::new("limit").unwrap(),
            bytes::Bytes::from(vec![0; 64]),
            QoS::AtMostOnce,
        )))
        .await
        .unwrap();
        let packet = timeout(Duration::from_secs(2), connection.read.next())
            .await
            .unwrap();
        assert!(matches!(packet, Some(Err(_))), "{version:?}: {packet:?}");
    }
}

#[tokio::test]
async fn configured_packet_limit_can_exceed_the_default() {
    let config = ClientConfig::default()
        .protocol_version(ProtocolVersion::V5)
        .max_packet_size(2 * 1024 * 1024);
    let (mut connection, mut peer) = negotiated(config, Properties::new()).await;
    peer.send(Packet::Publish(Publish::new(
        TopicName::new("large").unwrap(),
        bytes::Bytes::from(vec![0; 1024 * 1024 + 1]),
        QoS::AtMostOnce,
    )))
    .await
    .unwrap();
    let packet = timeout(Duration::from_secs(2), connection.read.next())
        .await
        .unwrap();
    assert!(matches!(packet, Some(Ok(Packet::Publish(_)))));
}

#[tokio::test]
async fn inbound_aliases_follow_connect_limit_independently_of_connack_limit() {
    for (local, peer_limit, alias, delivered) in [
        (Some(4), 0, 4, true),
        (None, 4, 1, false),
        (Some(1), 4, 2, false),
    ] {
        let config = ClientConfig::default()
            .protocol_version(ProtocolVersion::V5)
            .topic_alias_max(local);
        let props = [Property::TopicAliasMaximum(peer_limit)]
            .into_iter()
            .collect();
        let (mut connection, mut peer) = negotiated(config, props).await;
        peer.send(Packet::Publish(
            Publish::new(
                TopicName::new("alias/inbound").unwrap(),
                bytes::Bytes::from_static(b"data"),
                QoS::AtMostOnce,
            )
            .props([Property::TopicAlias(alias)].into_iter().collect()),
        ))
        .await
        .unwrap();
        let packet = timeout(Duration::from_secs(2), connection.read.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let actions = connection
            .session
            .handle(Event::Inbound(packet), std::time::Instant::now());
        assert_eq!(
            actions
                .iter()
                .any(|action| matches!(action, Action::Deliver(_))),
            delivered,
            "local={local:?}, peer={peer_limit}"
        );
    }
}

#[tokio::test]
async fn outbound_aliases_follow_connack_limit_independently_of_connect_limit() {
    let config = ClientConfig::default()
        .protocol_version(ProtocolVersion::V5)
        .topic_alias_max(Some(0));
    let props = [Property::TopicAliasMaximum(2)].into_iter().collect();
    let (mut connection, _peer) = negotiated(config, props).await;
    for (topic, alias) in [("first", 1), ("second", 2)] {
        let actions = connection.session.handle(
            Event::Send(Message::new(
                TopicName::new(topic).unwrap(),
                bytes::Bytes::new(),
                QoS::AtMostOnce,
            )),
            std::time::Instant::now(),
        );
        assert!(actions.iter().any(|action| matches!(action, Action::Send(Packet::Publish(publish)) if publish.props.get(PropertyId::TopicAlias) == Some(&Property::TopicAlias(alias)))));
    }
}
mod packet_size;
