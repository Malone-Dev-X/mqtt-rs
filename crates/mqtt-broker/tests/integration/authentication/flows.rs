use mqtt_proto::packet::{PacketId, Publish, SubRequest, Subscribe, SubscribeOptions};
use mqtt_proto::properties::Properties;
use mqtt_proto::topic::{TopicFilter, TopicName};
use mqtt_proto::{Packet, QoS, ReasonCode};

use super::peer::{METHOD, TestBroker};

#[test]
fn default_reauthentication_rejects_and_debug_omits_data() {
    use mqtt_broker::auth::{AllowAllAuth, AuthResult, Authenticator, Identity};

    let identity = Identity {
        principal: "user".into(),
        client_id: "client".into(),
        groups: Vec::new(),
    };
    let mut reply = AllowAllAuth.auth_challenge(&identity, b"request");
    assert_eq!(reply.result, AuthResult::Reject);
    assert!(reply.data.is_empty());
    reply.data = bytes::Bytes::from_static(b"private");
    assert!(!format!("{reply:?}").contains("private"));
}

#[tokio::test]
async fn empty_challenge_and_final_data_are_valid() {
    let broker = TestBroker::start().await;
    let mut peer = broker.connect("empty", Some(METHOD)).await;
    peer.auth(ReasonCode::Reauthenticate, Some(METHOD), b"")
        .await;
    peer.expect_auth_data(ReasonCode::ContinueAuthentication, b"")
        .await;
    peer.auth(
        ReasonCode::ContinueAuthentication,
        Some(METHOD),
        b"empty-final",
    )
    .await;
    peer.expect_auth_data(ReasonCode::Success, b"").await;
}

#[tokio::test]
async fn maximum_length_proof_is_delivered_intact() {
    let broker = TestBroker::start().await;
    let mut peer = broker.connect("maximum", Some(METHOD)).await;
    peer.auth(ReasonCode::Reauthenticate, Some(METHOD), b"maximum")
        .await;
    peer.expect_auth_data(ReasonCode::Success, &vec![42; 65535])
        .await;
}

#[tokio::test]
async fn oversized_challenge_or_proof_fails_closed() {
    for data in [b"long-challenge".as_slice(), b"long-proof"] {
        let broker = TestBroker::start().await;
        let mut peer = broker.connect("oversized", Some(METHOD)).await;
        peer.auth(ReasonCode::Reauthenticate, Some(METHOD), data)
            .await;
        peer.expect_closed(ReasonCode::ImplementationSpecificError)
            .await;
    }
}

#[tokio::test]
async fn proof_must_fit_the_complete_packet_limit() {
    let broker = TestBroker::start().await;
    let mut peer = broker
        .connect_with_limit("limited", Some(METHOD), Some(65535))
        .await;
    peer.auth(ReasonCode::Reauthenticate, Some(METHOD), b"maximum")
        .await;
    peer.expect_eof().await;
    assert_eq!(broker.calls(), 1);
}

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
