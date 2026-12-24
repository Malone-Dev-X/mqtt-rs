use super::*;
use mqtt_proto::packet::{Connack, PacketId, Suback, SubackEntry};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::Framed;

pub(super) type Peer = Framed<TcpStream, mqtt_codec::MqttCodec>;

pub(super) async fn connect(
    version: ProtocolVersion,
    props: Properties,
) -> (Client, Peer, crate::EventReceiver) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = ClientConfig::new(
        format!("mqtt://{}", listener.local_addr().unwrap()),
        "capabilities",
    )
    .protocol_version(version)
    .keep_alive(0);
    let (client, mut events) = Client::connect(config).await.unwrap();
    let (stream, _) = timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut peer = Framed::new(stream, mqtt_codec::MqttCodec::with_default_limit(version));
    assert!(matches!(next(&mut peer).await, Packet::Connect(_)));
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

pub(super) async fn next(peer: &mut Peer) -> Packet {
    timeout(Duration::from_secs(2), peer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

pub(super) async fn rejected<T: std::fmt::Debug>(
    request: impl std::future::Future<Output = Result<T, ClientError>>,
    peer: &mut Peer,
    reason: ReasonCode,
) {
    tokio::select! {
        biased;
        result = timeout(Duration::from_secs(2), request) => {
            let error = result.expect("unsupported request must fail locally").expect_err("unsupported request succeeded");
            assert!(matches!(error, ClientError::UnsupportedByServer { reason: actual } if actual == reason), "{error}");
        }
        packet = peer.next() => panic!("unsupported request reached the wire: {packet:?}"),
    }
}

pub(super) async fn subscribe(
    client: &Client,
    peer: &mut Peer,
    filter: &str,
    options: SubscribeOptions,
) -> PacketId {
    let server = async {
        let Packet::Subscribe(packet) = next(peer).await else {
            panic!("expected SUBSCRIBE");
        };
        assert_eq!(packet.requests[0].filter.as_str(), filter);
        assert_eq!(packet.requests[0].options.qos, options.qos);
        assert_eq!(
            packet
                .props
                .get(mqtt_proto::PropertyId::SubscriptionIdentifier),
            options
                .subscription_id
                .map(Property::SubscriptionIdentifier)
                .as_ref()
        );
        peer.send(Packet::Suback(Suback {
            packet_id: packet.packet_id,
            entries: vec![SubackEntry {
                reason: ReasonCode::GrantedQoS2,
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
        packet.packet_id
    };
    let (result, id) = tokio::join!(client.subscribe_with_options(filter, options), server);
    result.unwrap();
    id
}

pub(super) async fn publish(client: &Client, peer: &mut Peer, qos: QoS, retain: bool) {
    assert_eq!(
        client
            .publish("capability/allowed", b"data", qos, retain)
            .await
            .unwrap(),
        PublishResult::Sent
    );
    assert!(matches!(next(peer).await, Packet::Publish(p) if p.qos == qos && p.retain == retain));
}
