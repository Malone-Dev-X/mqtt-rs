use super::peer::*;
use bytes::Bytes;
use mqtt_broker::StoredSession;
use mqtt_proto::packet::{Connect, Disconnect, LastWill};
use mqtt_proto::properties::{Properties, Property};
use mqtt_proto::{Packet, ProtocolVersion, QoS, ReasonCode, TopicName};
use std::sync::atomic::Ordering;
use std::time::Duration;

#[tokio::test]
async fn initial_authentication_deadline_is_not_refreshed_by_challenges() {
    let broker = TestBroker::start(Duration::from_millis(300)).await;
    let mut peer = broker.connect("deadline", b"again").await;
    peer.challenge(b"repeat").await;
    tokio::time::sleep(Duration::from_millis(180)).await;
    peer.respond(b"again").await;
    peer.challenge(b"repeat").await;
    tokio::time::timeout(Duration::from_millis(220), peer.closed())
        .await
        .unwrap();
    assert_eq!(broker.trace.dropped.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn shutdown_interrupts_a_pending_initial_exchange() {
    let broker = TestBroker::start(Duration::from_secs(60)).await;
    let mut peer = broker.connect("shutdown", b"initial").await;
    peer.challenge(b"challenge-1").await;
    broker.shared.request_shutdown();
    tokio::time::timeout(Duration::from_secs(1), peer.closed())
        .await
        .unwrap();
    assert_eq!(broker.trace.dropped.load(Ordering::SeqCst), 1);
    assert_eq!(broker.shared.registry.len(), 0);
}

#[tokio::test]
async fn disconnect_cancels_initial_authentication_without_a_session() {
    let broker = TestBroker::start(Duration::from_secs(2)).await;
    let mut peer = broker.connect("cancel", b"initial").await;
    peer.challenge(b"challenge-1").await;
    peer.send(Packet::Disconnect(Disconnect {
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await;
    peer.closed().await;
    assert_eq!(broker.trace.dropped.load(Ordering::SeqCst), 1);
    assert_eq!(broker.shared.registry.len(), 0);
    assert!(
        broker
            .shared
            .sessions
            .load_session("cancel")
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn eof_releases_exchange_and_reconnect_starts_from_initial_data() {
    let broker = TestBroker::start(Duration::from_secs(2)).await;
    let mut first = broker.connect("eof", b"initial").await;
    first.challenge(b"challenge-1").await;
    drop(first);
    broker.trace.wait_dropped(1).await;
    let mut second = broker.connect("eof", b"initial").await;
    second.challenge(b"challenge-1").await;
    drop(second);
    broker.trace.wait_dropped(2).await;
    assert_eq!(broker.shared.registry.len(), 0);
    assert_eq!(broker.trace.created.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn pending_same_id_exchanges_have_independent_state() {
    let broker = TestBroker::start(Duration::from_secs(2)).await;
    let mut first = broker.connect("same", b"initial").await;
    let mut second = broker.connect("same", b"initial").await;
    first.challenge(b"challenge-1").await;
    second.challenge(b"challenge-1").await;
    second.respond(b"response-1").await;
    first.respond(b"response-1").await;
    second.challenge(b"challenge-2").await;
    first.challenge(b"challenge-2").await;
    assert_eq!(broker.shared.registry.len(), 0);
    first.respond(b"deny").await;
    second.respond(b"deny").await;
    assert!(
        matches!(first.recv().await, Packet::Connack(ack) if ack.reason == ReasonCode::NotAuthorized)
    );
    assert!(
        matches!(second.recv().await, Packet::Connack(ack) if ack.reason == ReasonCode::NotAuthorized)
    );
    first.closed().await;
    second.closed().await;
    assert_eq!(broker.trace.created.load(Ordering::SeqCst), 2);
    assert_eq!(broker.trace.dropped.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn failed_initial_authentication_cannot_take_over_or_publish_will() {
    let broker = TestBroker::start(Duration::from_secs(2)).await;
    let mut owner = broker
        .open(
            Connect::new(ProtocolVersion::V5, "owner")
                .clean_start(false)
                .props([Property::SessionExpiryInterval(60)].into_iter().collect()),
        )
        .await;
    assert!(
        matches!(owner.recv().await, Packet::Connack(ack) if ack.reason == ReasonCode::Success)
    );
    let connect = Connect::new(ProtocolVersion::V5, "owner")
        .props(
            [
                Property::AuthenticationMethod(METHOD.into()),
                Property::AuthenticationData(Bytes::from_static(b"initial")),
            ]
            .into_iter()
            .collect(),
        )
        .will(
            LastWill::new(
                TopicName::new("auth/will").unwrap(),
                Bytes::from_static(b"must-not-publish"),
                QoS::AtMostOnce,
            )
            .retain(true),
        );
    let mut denied = broker.open(connect).await;
    denied.challenge(b"challenge-1").await;
    owner.send(Packet::Pingreq).await;
    assert!(matches!(owner.recv().await, Packet::Pingresp));
    denied.respond(b"deny").await;
    assert!(
        matches!(denied.recv().await, Packet::Connack(ack) if ack.reason == ReasonCode::NotAuthorized)
    );
    denied.closed().await;
    owner.send(Packet::Pingreq).await;
    assert!(matches!(owner.recv().await, Packet::Pingresp));
    assert_eq!(broker.shared.registry.len(), 1);
    assert!(
        broker
            .shared
            .sessions
            .load_session("owner")
            .unwrap()
            .is_some()
    );
    assert!(
        broker
            .shared
            .retained
            .get(&TopicName::new("auth/will").unwrap())
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn failed_initial_authentication_preserves_stored_session() {
    let broker = TestBroker::start(Duration::from_secs(2)).await;
    broker
        .shared
        .sessions
        .save_session(&StoredSession::new("stored", false).principal("alice"))
        .unwrap();
    let mut peer = broker.connect("stored", b"initial").await;
    peer.challenge(b"challenge-1").await;
    peer.respond(b"deny").await;
    assert!(
        matches!(peer.recv().await, Packet::Connack(ack) if ack.reason == ReasonCode::NotAuthorized)
    );
    peer.closed().await;
    let stored = broker
        .shared
        .sessions
        .load_session("stored")
        .unwrap()
        .unwrap();
    assert_eq!(stored.principal.as_deref(), Some("alice"));
}
