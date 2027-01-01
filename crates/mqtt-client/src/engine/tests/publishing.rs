use super::*;
use mqtt_proto::packet::{Connack, PacketId, Puback, Pubcomp, Publish, Pubrec, Pubrel};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_util::codec::Framed;

mod acknowledgments;
mod completion;
mod ordering;
mod reconnect;

#[tokio::test]
async fn v5_disconnect_preserves_reason_before_eof() {
    let (_client, mut peer, mut events) = connected_peer(ProtocolVersion::V5).await;
    peer.send(Packet::Disconnect(mqtt_proto::Disconnect {
        reason: ReasonCode::NotAuthorized,
        props: Properties::new(),
    }))
    .await
    .unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(2), events.recv()).await,
        Ok(Some(ClientEvent::Disconnected {
            reason: Some(ReasonCode::NotAuthorized)
        }))
    ));
}

#[tokio::test]
async fn invalid_publish_properties_never_reach_peer() {
    let (client, mut peer, _events) = connected_peer(ProtocolVersion::V5).await;
    for property in [
        Property::SubscriptionIdentifier(9),
        Property::SessionExpiryInterval(60),
        Property::TopicAlias(0),
        Property::ResponseTopic("bad/#".into()),
        Property::MaximumQoS(2),
    ] {
        let mut props = Properties::new();
        props.insert(property).unwrap();
        let result = timeout(
            Duration::from_secs(1),
            client.publish_properties(
                "events/outbound",
                b"payload",
                QoS::AtLeastOnce,
                false,
                props,
            ),
        )
        .await;
        assert!(
            matches!(result, Ok(Err(ClientError::Proto(_)))),
            "invalid publish property must fail locally: {result:?}"
        );
    }
    publish(&client, &mut peer, QoS::AtLeastOnce).await;
}

#[tokio::test]
async fn invalid_will_properties_fail_before_network() {
    for property in [
        Property::SubscriptionIdentifier(9),
        Property::SessionExpiryInterval(60),
        Property::ResponseTopic("bad/#".into()),
    ] {
        let mut will = mqtt_proto::packet::LastWill::new(
            TopicName::new("events/will").unwrap(),
            bytes::Bytes::from_static(b"gone"),
            QoS::AtLeastOnce,
        );
        will.props.insert(property).unwrap();
        let cfg = ClientConfig::new("mqtt://127.0.0.1:1", "invalid-will")
            .protocol_version(ProtocolVersion::V5)
            .set_will(will);
        let result = Client::connect(cfg).await;
        assert!(
            matches!(result, Err(ClientError::Proto(_))),
            "invalid Will property must fail locally"
        );
    }
}

#[tokio::test]
async fn v5_invalid_subscription_options_never_reach_peer() {
    let (client, mut peer, _events) = connected_peer(ProtocolVersion::V5).await;
    let options = mqtt_proto::SubscribeOptions::new(QoS::AtMostOnce);
    for (filter, opts) in [
        ("t", options.retain_handling(3)),
        ("t", options.retain_handling(4)),
        ("t", options.retain_handling(255)),
        ("$share/g/t", options.no_local()),
    ] {
        let result = timeout(
            Duration::from_secs(1),
            client.subscribe_with_options(filter, opts),
        )
        .await;
        assert!(matches!(result, Ok(Err(crate::ClientError::Proto(_)))));
    }
    publish(&client, &mut peer, QoS::AtLeastOnce).await;
}

type Peer = Framed<TcpStream, mqtt_codec::MqttCodec>;
type Events = crate::EventReceiver;
const VERSIONS: [ProtocolVersion; 3] = [
    ProtocolVersion::V31,
    ProtocolVersion::V311,
    ProtocolVersion::V5,
];

async fn next_packet(peer: &mut Peer) -> Packet {
    timeout(Duration::from_secs(2), peer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

async fn connected_peer(version: ProtocolVersion) -> (Client, Peer, Events) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("mqtt://{}", listener.local_addr().unwrap());
    let cfg = ClientConfig::new(uri, "publish-regression").protocol_version(version);
    let (client, mut events) = Client::connect(cfg).await.unwrap();
    let (stream, _) = timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut peer = Framed::new(stream, mqtt_codec::MqttCodec::with_default_limit(version));
    assert!(matches!(next_packet(&mut peer).await, Packet::Connect(_)));
    peer.send(Packet::Connack(Connack {
        session_present: false,
        reason: ReasonCode::Success,
        props: Properties::new(),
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

async fn publish(client: &Client, peer: &mut Peer, qos: QoS) -> PacketId {
    assert_eq!(
        client
            .publish("events/outbound", b"payload", qos, false)
            .await
            .unwrap(),
        PublishResult::Sent
    );
    let Packet::Publish(message) = next_packet(peer).await else {
        panic!("expected PUBLISH");
    };
    message.packet_id.unwrap()
}

async fn assert_no_event(events: &mut Events) {
    assert!(
        timeout(Duration::from_millis(50), events.recv())
            .await
            .is_err()
    );
}

async fn assert_published(events: &mut Events, id: PacketId) {
    let event = timeout(Duration::from_secs(2), events.recv())
        .await
        .expect("matching publication acknowledgment did not emit Published");
    assert!(
        matches!(&event, Some(ClientEvent::Published { packet_id, .. }) if *packet_id == Some(id.0)),
        "expected Published for {id:?}, got {event:?}"
    );
}

#[tokio::test]
async fn qos1_ack_emits_one_matching_publication_event() {
    for version in VERSIONS {
        let (client, mut peer, mut events) = connected_peer(version).await;
        let id = publish(&client, &mut peer, QoS::AtLeastOnce).await;
        let ack = |packet_id| {
            Packet::Puback(Puback {
                packet_id,
                reason: ReasonCode::Success,
                props: Properties::new(),
            })
        };
        peer.send(ack(PacketId(id.0 + 1))).await.unwrap();
        assert_no_event(&mut events).await;
        peer.send(ack(id)).await.unwrap();
        assert_published(&mut events, id).await;
        peer.send(ack(id)).await.unwrap();
        assert_no_event(&mut events).await;
        client.disconnect().await;
    }
}

#[tokio::test]
async fn qos2_emits_publication_event_only_after_pubcomp() {
    for version in VERSIONS {
        let (client, mut peer, mut events) = connected_peer(version).await;
        let id = publish(&client, &mut peer, QoS::ExactlyOnce).await;
        peer.send(Packet::Pubrec(Pubrec {
            packet_id: id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
        assert!(matches!(next_packet(&mut peer).await, Packet::Pubrel(p) if p.packet_id == id));
        assert_no_event(&mut events).await;
        let ack = |packet_id| {
            Packet::Pubcomp(Pubcomp {
                packet_id,
                reason: ReasonCode::Success,
                props: Properties::new(),
            })
        };
        peer.send(ack(PacketId(id.0 + 1))).await.unwrap();
        assert_no_event(&mut events).await;
        peer.send(ack(id)).await.unwrap();
        assert_published(&mut events, id).await;
        peer.send(ack(id)).await.unwrap();
        assert_no_event(&mut events).await;
        client.disconnect().await;
    }
}

#[tokio::test]
async fn incoming_qos2_with_same_id_does_not_complete_outbound_publication() {
    for version in VERSIONS {
        let (client, mut peer, mut events) = connected_peer(version).await;
        let id = publish(&client, &mut peer, QoS::AtLeastOnce).await;
        peer.send(Packet::Publish(
            Publish::new(
                TopicName::new("events/inbound").unwrap(),
                bytes::Bytes::from_static(b"incoming"),
                QoS::ExactlyOnce,
            )
            .packet_id(Some(id)),
        ))
        .await
        .unwrap();
        assert!(matches!(next_packet(&mut peer).await, Packet::Pubrec(p) if p.packet_id == id));
        peer.send(Packet::Pubrel(Pubrel {
            packet_id: id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
        assert!(matches!(next_packet(&mut peer).await, Packet::Pubcomp(p) if p.packet_id == id));
        assert!(matches!(
            timeout(Duration::from_secs(2), events.recv()).await.unwrap(),
            Some(ClientEvent::Message(message)) if message.payload.as_ref() == b"incoming"
        ));
        assert_no_event(&mut events).await;
        peer.send(Packet::Puback(Puback {
            packet_id: id,
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
        assert_published(&mut events, id).await;
        client.disconnect().await;
    }
}
