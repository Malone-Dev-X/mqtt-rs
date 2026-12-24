use mqtt_proto::{Packet, ReasonCode};

use super::peer::{METHOD, TestBroker};

#[tokio::test]
async fn auth_requires_a_method_from_this_connect() {
    let broker = TestBroker::start().await;
    let mut peer = broker.connect("auth-unnegotiated", None).await;
    peer.auth(ReasonCode::Reauthenticate, Some(METHOD), b"allow")
        .await;
    peer.expect_closed(ReasonCode::ProtocolError).await;
    assert_eq!(broker.calls(), 0);
}

#[tokio::test]
async fn auth_requires_the_original_method_on_every_packet() {
    for method in [None, Some("other-method")] {
        let broker = TestBroker::start().await;
        let mut peer = broker.connect("auth-method", Some(METHOD)).await;
        peer.auth(ReasonCode::Reauthenticate, method, b"allow")
            .await;
        peer.expect_closed(ReasonCode::ProtocolError).await;
        assert_eq!(broker.calls(), 0);
    }
}

#[tokio::test]
async fn client_cannot_send_auth_success() {
    for exchanging in [false, true] {
        let broker = TestBroker::start().await;
        let mut peer = broker.connect("auth-direction", Some(METHOD)).await;
        if exchanging {
            peer.auth(ReasonCode::Reauthenticate, Some(METHOD), b"continue")
                .await;
            peer.expect_auth(ReasonCode::ContinueAuthentication).await;
        }
        peer.auth(ReasonCode::Success, Some(METHOD), b"allow").await;
        peer.expect_closed(ReasonCode::ProtocolError).await;
        assert_eq!(broker.calls(), usize::from(exchanging));
    }
}

#[tokio::test]
async fn continue_requires_an_active_reauthentication() {
    let broker = TestBroker::start().await;
    let mut peer = broker.connect("auth-not-started", Some(METHOD)).await;
    peer.auth(ReasonCode::ContinueAuthentication, Some(METHOD), b"allow")
        .await;
    peer.expect_closed(ReasonCode::ProtocolError).await;
    assert_eq!(broker.calls(), 0);
}

#[tokio::test]
async fn completed_reauthentication_rejects_a_stray_continue() {
    let broker = TestBroker::start().await;
    let mut peer = broker.connect("auth-finished", Some(METHOD)).await;
    peer.auth(ReasonCode::Reauthenticate, Some(METHOD), b"allow")
        .await;
    peer.expect_auth(ReasonCode::Success).await;
    peer.auth(ReasonCode::ContinueAuthentication, Some(METHOD), b"allow")
        .await;
    peer.expect_closed(ReasonCode::ProtocolError).await;
    assert_eq!(broker.calls(), 1);
}

#[tokio::test]
async fn active_reauthentication_rejects_a_second_start() {
    let broker = TestBroker::start().await;
    let mut peer = broker.connect("auth-restart", Some(METHOD)).await;
    peer.auth(ReasonCode::Reauthenticate, Some(METHOD), b"continue")
        .await;
    peer.expect_auth(ReasonCode::ContinueAuthentication).await;
    peer.auth(ReasonCode::Reauthenticate, Some(METHOD), b"allow")
        .await;
    peer.expect_closed(ReasonCode::ProtocolError).await;
    assert_eq!(broker.calls(), 1);
}

#[tokio::test]
async fn continuation_cannot_change_or_omit_the_method() {
    for method in [None, Some("other-method")] {
        let broker = TestBroker::start().await;
        let mut peer = broker.connect("auth-change", Some(METHOD)).await;
        peer.auth(ReasonCode::Reauthenticate, Some(METHOD), b"continue")
            .await;
        peer.expect_auth(ReasonCode::ContinueAuthentication).await;
        peer.auth(ReasonCode::ContinueAuthentication, method, b"allow")
            .await;
        peer.expect_closed(ReasonCode::ProtocolError).await;
        assert_eq!(broker.calls(), 1);
    }
}

#[tokio::test]
async fn reconnect_does_not_inherit_authentication_method_or_phase() {
    let broker = TestBroker::start().await;
    let mut first = broker.connect("auth-reconnected", Some(METHOD)).await;
    first
        .auth(ReasonCode::Reauthenticate, Some(METHOD), b"continue")
        .await;
    first.expect_auth(ReasonCode::ContinueAuthentication).await;
    first
        .send(Packet::Disconnect(mqtt_proto::packet::Disconnect {
            reason: ReasonCode::Success,
            props: mqtt_proto::properties::Properties::new(),
        }))
        .await;
    let mut second = broker.connect("auth-reconnected", Some(METHOD)).await;
    second
        .auth(ReasonCode::ContinueAuthentication, Some(METHOD), b"allow")
        .await;
    second.expect_closed(ReasonCode::ProtocolError).await;
    let mut third = broker.connect("auth-reconnected", None).await;
    third
        .auth(ReasonCode::Reauthenticate, Some(METHOD), b"allow")
        .await;
    third.expect_closed(ReasonCode::ProtocolError).await;
    assert_eq!(broker.calls(), 1);
}
