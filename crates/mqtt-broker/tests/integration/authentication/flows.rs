use mqtt_proto::packet::{PacketId, Publish, SubRequest, Subscribe, SubscribeOptions};
use mqtt_proto::properties::Properties;
use mqtt_proto::topic::{TopicFilter, TopicName};
use mqtt_proto::{Packet, QoS, ReasonCode};

use super::peer::{METHOD, TestBroker};

#[tokio::test]
async fn enhanced_auth_continue_keeps_connection() {
    let broker = TestBroker::start().await;
    let mut peer = broker.connect("auth-continue", Some(METHOD)).await;
    peer.auth(ReasonCode::Reauthenticate, Some(METHOD), b"continue")
        .await;
    peer.expect_auth(ReasonCode::ContinueAuthentication).await;
    peer.send(Packet::Pingreq).await;
    assert!(matches!(peer.recv().await, Packet::Pingresp));
    peer.auth(
        ReasonCode::ContinueAuthentication,
        Some(METHOD),
        b"continue",
    )
    .await;
    peer.expect_auth(ReasonCode::ContinueAuthentication).await;
    peer.auth(ReasonCode::ContinueAuthentication, Some(METHOD), b"allow")
        .await;
    peer.expect_auth(ReasonCode::Success).await;
    assert_eq!(broker.calls(), 3);
}

#[tokio::test]
async fn enhanced_auth_reject_closes_connection() {
    let broker = TestBroker::start().await;
    let mut peer = broker.connect("auth-reject", Some(METHOD)).await;
    peer.auth(ReasonCode::Reauthenticate, Some(METHOD), b"reject")
        .await;
    peer.expect_closed(ReasonCode::NotAuthorized).await;
    assert_eq!(broker.calls(), 1);
}

#[tokio::test]
async fn successful_reauthentication_can_start_again() {
    let broker = TestBroker::start().await;
    let mut peer = broker.connect("auth-repeat", Some(METHOD)).await;
    for _ in 0..2 {
        peer.auth(ReasonCode::Reauthenticate, Some(METHOD), b"allow")
            .await;
        peer.expect_auth(ReasonCode::Success).await;
    }
    peer.send(Packet::Pingreq).await;
    assert!(matches!(peer.recv().await, Packet::Pingresp));
    assert_eq!(broker.calls(), 2);
}

#[tokio::test]
async fn reauthentication_does_not_block_publish_or_subscribe() {
    let broker = TestBroker::start().await;
    let mut peer = broker.connect("auth-data-flow", Some(METHOD)).await;
    peer.auth(ReasonCode::Reauthenticate, Some(METHOD), b"continue")
        .await;
    peer.expect_auth(ReasonCode::ContinueAuthentication).await;
    peer.send(Packet::Subscribe(Subscribe {
        packet_id: PacketId::new(1).unwrap(),
        requests: vec![SubRequest {
            filter: TopicFilter::new("auth/messages").unwrap(),
            options: SubscribeOptions::new(QoS::AtMostOnce),
        }],
        props: Properties::new(),
    }))
    .await;
    assert!(
        matches!(peer.recv().await, Packet::Suback(s) if s.entries[0].reason == ReasonCode::Success)
    );
    peer.send(Packet::Publish(Publish::new(
        TopicName::new("auth/messages").unwrap(),
        bytes::Bytes::from_static(b"during-auth"),
        QoS::AtMostOnce,
    )))
    .await;
    assert!(
        matches!(peer.recv().await, Packet::Publish(p) if p.payload.as_ref() == b"during-auth")
    );
    peer.auth(ReasonCode::ContinueAuthentication, Some(METHOD), b"allow")
        .await;
    peer.expect_auth(ReasonCode::Success).await;
}

#[tokio::test]
async fn rejection_after_a_challenge_closes_connection() {
    let broker = TestBroker::start().await;
    let mut peer = broker.connect("auth-late-reject", Some(METHOD)).await;
    peer.auth(ReasonCode::Reauthenticate, Some(METHOD), b"continue")
        .await;
    peer.expect_auth(ReasonCode::ContinueAuthentication).await;
    peer.auth(ReasonCode::ContinueAuthentication, Some(METHOD), b"reject")
        .await;
    peer.expect_closed(ReasonCode::NotAuthorized).await;
    assert_eq!(broker.calls(), 2);
}
