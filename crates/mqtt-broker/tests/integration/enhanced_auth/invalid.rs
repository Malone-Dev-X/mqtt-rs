use super::peer::*;
use mqtt_proto::packet::{Connect, Publish};
use mqtt_proto::{Packet, ProtocolVersion, QoS, ReasonCode, TopicName};

#[tokio::test]
async fn oversized_algorithm_data_is_rejected_before_auth_or_admission() {
    for data in [b"large-challenge".as_slice(), b"large-final"] {
        let broker = TestBroker::start(Duration::from_secs(2)).await;
        let mut peer = broker.connect("oversized", data).await;
        assert!(
            matches!(peer.recv().await, Packet::Connack(ack) if ack.reason == ReasonCode::ImplementationSpecificError)
        );
        peer.closed().await;
        assert_eq!(broker.shared.registry.len(), 0);
    }
}
use std::time::Duration;

#[tokio::test]
async fn invalid_initial_responses_are_rejected_before_the_algorithm() {
    let packets = [
        auth(ReasonCode::ContinueAuthentication, None, b"response-1"),
        auth(
            ReasonCode::ContinueAuthentication,
            Some("other"),
            b"response-1",
        ),
        auth(ReasonCode::Success, Some(METHOD), b"response-1"),
        auth(ReasonCode::Reauthenticate, Some(METHOD), b"response-1"),
        Packet::Pingreq,
        Packet::Connect(Connect::new(ProtocolVersion::V5, "second")),
        Packet::Publish(Publish::new(
            TopicName::new("premature").unwrap(),
            bytes::Bytes::new(),
            QoS::AtMostOnce,
        )),
    ];
    for packet in packets {
        let broker = TestBroker::start(Duration::from_secs(2)).await;
        let mut peer = broker.connect("invalid", b"initial").await;
        peer.challenge(b"challenge-1").await;
        peer.send(packet).await;
        let Packet::Connack(ack) = peer.recv().await else {
            panic!("expected failure CONNACK");
        };
        assert_eq!(ack.reason, ReasonCode::ProtocolError);
        peer.closed().await;
        assert_eq!(broker.trace.inputs.lock().unwrap().len(), 1);
        assert_eq!(broker.shared.registry.len(), 0);
    }
}

#[tokio::test]
async fn authentication_data_without_a_method_is_rejected() {
    use mqtt_proto::properties::Property;
    let broker = TestBroker::start(Duration::from_secs(2)).await;
    let mut peer = broker
        .open(
            Connect::new(ProtocolVersion::V5, "no-method").props(
                [Property::AuthenticationData(bytes::Bytes::from_static(
                    b"initial",
                ))]
                .into_iter()
                .collect(),
            ),
        )
        .await;
    assert!(
        matches!(peer.recv().await, Packet::Connack(ack) if ack.reason == ReasonCode::ProtocolError)
    );
    peer.closed().await;
    assert!(broker.trace.inputs.lock().unwrap().is_empty());
}
