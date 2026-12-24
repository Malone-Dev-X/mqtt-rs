use super::peer::*;
use mqtt_proto::properties::{Property, PropertyId};
use mqtt_proto::{Packet, ReasonCode};
use std::sync::atomic::Ordering;
use std::time::Duration;

#[tokio::test]
async fn initial_exchange_transports_each_round_and_final_data() {
    let broker = TestBroker::start(Duration::from_secs(2)).await;
    let mut peer = broker.connect("multi-round", b"initial").await;
    peer.challenge(b"challenge-1").await;
    assert_eq!(broker.shared.registry.len(), 0);
    peer.respond(b"response-1").await;
    peer.challenge(b"challenge-2").await;
    peer.respond(b"response-2").await;
    let Packet::Connack(ack) = peer.recv().await else {
        panic!("expected CONNACK");
    };
    assert_eq!(ack.reason, ReasonCode::Success);
    assert_eq!(
        ack.props.get(PropertyId::AuthenticationMethod),
        Some(&Property::AuthenticationMethod(METHOD.into()))
    );
    assert!(
        matches!(ack.props.get(PropertyId::AuthenticationData), Some(Property::AuthenticationData(data)) if data.as_ref() == b"server-proof")
    );
    assert_eq!(
        *broker.trace.inputs.lock().unwrap(),
        vec![
            (0, b"initial".to_vec()),
            (0, b"response-1".to_vec()),
            (0, b"response-2".to_vec())
        ]
    );
    assert_eq!(broker.trace.created.load(Ordering::SeqCst), 1);
    assert_eq!(broker.trace.dropped.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn zero_round_success_returns_final_data() {
    let broker = TestBroker::start(Duration::from_secs(2)).await;
    let mut peer = broker.connect("zero-round", b"zero").await;
    let Packet::Connack(ack) = peer.recv().await else {
        panic!("expected immediate CONNACK");
    };
    assert_eq!(ack.reason, ReasonCode::Success);
    assert!(
        matches!(ack.props.get(PropertyId::AuthenticationData), Some(Property::AuthenticationData(data)) if data.as_ref() == b"server-proof")
    );
    assert_eq!(broker.trace.inputs.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn policy_rejection_uses_failure_connack_without_private_data() {
    let broker = TestBroker::start(Duration::from_secs(2)).await;
    let mut peer = broker.connect("denied", b"initial").await;
    peer.challenge(b"challenge-1").await;
    peer.respond(b"deny").await;
    let Packet::Connack(ack) = peer.recv().await else {
        panic!("expected failure CONNACK");
    };
    assert_eq!(ack.reason, ReasonCode::NotAuthorized);
    assert!(ack.props.is_empty());
    peer.closed().await;
    assert_eq!(broker.shared.registry.len(), 0);
    assert_eq!(broker.trace.dropped.load(Ordering::SeqCst), 1);
}
