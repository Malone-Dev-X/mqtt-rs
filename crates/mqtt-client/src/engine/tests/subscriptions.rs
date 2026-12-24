use super::*;
use mqtt_proto::packet::{Connack, PacketId, Suback, SubackEntry};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::codec::Framed;

mod packet_ids;
mod unsubscriptions;

type Peer = Framed<TcpStream, mqtt_codec::MqttCodec>;
type Pending = JoinHandle<Result<(), ClientError>>;
const VERSIONS: [ProtocolVersion; 3] = [
    ProtocolVersion::V31,
    ProtocolVersion::V311,
    ProtocolVersion::V5,
];

async fn connected_peer(version: ProtocolVersion) -> (Client, Peer) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("mqtt://{}", listener.local_addr().unwrap());
    let cfg = ClientConfig::new(uri, "suback-regression").protocol_version(version);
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
    (client, peer)
}

async fn next_packet(peer: &mut Peer) -> Packet {
    timeout(Duration::from_secs(2), peer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

async fn subscribe(client: &Client, peer: &mut Peer, filter: &str) -> (Pending, PacketId) {
    let client = client.clone();
    let filter = filter.to_owned();
    let pending = tokio::spawn(async move { client.subscribe(filter, QoS::AtLeastOnce).await });
    let Packet::Subscribe(request) = next_packet(peer).await else {
        panic!("expected SUBSCRIBE");
    };
    (pending, request.packet_id)
}

async fn suback(peer: &mut Peer, packet_id: PacketId, reason: ReasonCode) {
    peer.send(Packet::Suback(Suback {
        packet_id,
        entries: vec![SubackEntry { reason }],
        props: Properties::new(),
    }))
    .await
    .unwrap();
}

async fn still_pending(pending: &mut Pending) {
    assert!(
        timeout(Duration::from_millis(50), pending).await.is_err(),
        "subscribe returned before its matching SUBACK"
    );
}

async fn completed(pending: Pending) -> Result<(), ClientError> {
    timeout(Duration::from_secs(2), pending)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn subscribe_waits_for_matching_suback() {
    for version in VERSIONS {
        let (client, mut peer) = connected_peer(version).await;
        let (mut pending, id) = subscribe(&client, &mut peer, "suback/wait").await;
        still_pending(&mut pending).await;
        let wrong_id = PacketId(if id.0 == 1 { 2 } else { 1 });
        suback(&mut peer, wrong_id, ReasonCode::GrantedQoS1).await;
        still_pending(&mut pending).await;
        suback(&mut peer, id, ReasonCode::GrantedQoS1).await;
        completed(pending).await.unwrap();
        client.disconnect().await;
    }
}

#[tokio::test]
async fn concurrent_subscriptions_complete_in_suback_order() {
    let (client, mut peer) = connected_peer(ProtocolVersion::V5).await;
    let (mut first, first_id) = subscribe(&client, &mut peer, "suback/first").await;
    let (second, second_id) = subscribe(&client, &mut peer, "suback/second").await;
    assert_ne!(first_id, second_id);
    suback(&mut peer, second_id, ReasonCode::GrantedQoS1).await;
    completed(second).await.unwrap();
    still_pending(&mut first).await;
    suback(&mut peer, first_id, ReasonCode::GrantedQoS1).await;
    completed(first).await.unwrap();
    client.disconnect().await;
}

#[tokio::test]
async fn subscribe_reports_broker_rejection() {
    for version in VERSIONS {
        let (client, mut peer) = connected_peer(version).await;
        let (pending, id) = subscribe(&client, &mut peer, "suback/rejected").await;
        let reason = if version == ProtocolVersion::V5 {
            ReasonCode::NotAuthorized
        } else {
            ReasonCode::UnspecifiedError
        };
        suback(&mut peer, id, reason).await;
        let error = completed(pending)
            .await
            .expect_err("SUBACK rejected subscription");
        assert!(error.to_string().contains(&format!("{reason:?}")));
        client.disconnect().await;
    }
}

#[tokio::test]
async fn disconnect_releases_pending_subscription() {
    let (client, mut peer) = connected_peer(ProtocolVersion::V5).await;
    let (pending, _) = subscribe(&client, &mut peer, "suback/disconnected").await;
    drop(peer);
    assert!(completed(pending).await.is_err());
    drop(client);
}

#[tokio::test]
async fn subscribe_times_out_when_suback_is_missing() {
    let (client, mut peer) = connected_peer(ProtocolVersion::V5).await;
    let (pending, _) = subscribe(&client, &mut peer, "suback/timeout").await;
    let result = timeout(Duration::from_secs(12), pending)
        .await
        .unwrap()
        .unwrap();
    let error = result.expect_err("missing SUBACK must time out");
    assert!(error.to_string().contains("SUBACK"));
    client.disconnect().await;
}
