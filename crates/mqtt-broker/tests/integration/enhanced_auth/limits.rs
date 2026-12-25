use super::peer::*;
use bytes::Bytes;
use mqtt_broker::StoredSession;
use mqtt_proto::packet::{Connect, LastWill};
use mqtt_proto::properties::Property;
use mqtt_proto::{Packet, ProtocolVersion, QoS, ReasonCode, TopicName};
use std::time::Duration;

fn connect(id: &str, data: &'static [u8], limit: u32) -> Connect {
    Connect::new(ProtocolVersion::V5, id).props(
        [
            Property::AuthenticationMethod(METHOD.into()),
            Property::AuthenticationData(Bytes::from_static(data)),
            Property::MaximumPacketSize(limit),
        ]
        .into_iter()
        .collect(),
    )
}

#[tokio::test]
async fn challenge_packet_must_fit_the_clients_advertised_limit() {
    for (data, limit) in [(b"packet-challenge".as_slice(), 64), (b"initial", 24)] {
        let broker = TestBroker::start(Duration::from_secs(2)).await;
        let mut peer = broker.open(connect("challenge-limit", data, limit)).await;
        assert!(
            matches!(peer.recv().await, Packet::Connack(ack) if ack.reason == ReasonCode::PacketTooLarge)
        );
        peer.closed().await;
        assert_eq!(broker.shared.registry.len(), 0);
    }
}

#[tokio::test]
async fn oversized_final_packet_cannot_displace_an_existing_owner() {
    for (data, limit) in [(b"packet-final".as_slice(), 64), (b"zero", 32)] {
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
        let mut candidate = broker
            .open(
                connect("owner", data, limit).will(
                    LastWill::new(
                        TopicName::new("auth/limit-will").unwrap(),
                        Bytes::from_static(b"must-not-publish"),
                        QoS::AtMostOnce,
                    )
                    .retain(true),
                ),
            )
            .await;
        let response = candidate.recv().await;
        // Check the owner before the rejection assertion to expose premature takeover.
        owner.send(Packet::Pingreq).await;
        assert!(matches!(owner.recv().await, Packet::Pingresp));
        assert!(
            matches!(response, Packet::Connack(ack) if ack.reason == ReasonCode::PacketTooLarge)
        );
        candidate.closed().await;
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
                .get(&TopicName::new("auth/limit-will").unwrap())
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
async fn oversized_final_packet_preserves_a_stored_session() {
    let broker = TestBroker::start(Duration::from_secs(2)).await;
    broker
        .shared
        .sessions
        .save_session(&StoredSession::new("stored", false).principal("anonymous"))
        .unwrap();
    let mut peer = broker.open(connect("stored", b"packet-final", 64)).await;
    let response = peer.recv().await;
    assert!(
        broker
            .shared
            .sessions
            .load_session("stored")
            .unwrap()
            .is_some()
    );
    assert!(matches!(response, Packet::Connack(ack) if ack.reason == ReasonCode::PacketTooLarge));
    peer.closed().await;
    assert_eq!(broker.shared.registry.len(), 0);
}

#[tokio::test]
async fn final_packet_size_includes_the_assigned_client_id() {
    let broker = TestBroker::start(Duration::from_secs(2)).await;
    // The ordinary proof fits 48 bytes, but the assigned identifier does not.
    let mut peer = broker.open(connect("", b"zero", 48)).await;
    assert!(
        matches!(peer.recv().await, Packet::Connack(ack) if ack.reason == ReasonCode::PacketTooLarge)
    );
    peer.closed().await;
    assert_eq!(broker.shared.registry.len(), 0);
}

#[tokio::test]
async fn too_small_limit_closes_without_sending_an_oversized_rejection() {
    let broker = TestBroker::start(Duration::from_secs(2)).await;
    let mut peer = broker
        .open(connect("tiny-limit", b"packet-challenge", 4))
        .await;
    peer.closed().await;
    assert_eq!(broker.shared.registry.len(), 0);
}

#[tokio::test]
async fn inbound_auth_frame_exceeding_broker_limit_closes_connection() {
    let broker = TestBroker::start_with_limit(Duration::from_secs(2), 64).await;
    let mut peer = broker.connect("auth-limit", b"initial").await;
    peer.challenge(b"challenge-1").await;
    const LARGE_AUTH: &[u8] = &[b'x'; 64];
    peer.send(auth(
        ReasonCode::ContinueAuthentication,
        Some(METHOD),
        LARGE_AUTH,
    ))
    .await;
    peer.closed().await;
    assert_eq!(
        broker
            .trace
            .created
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(
        broker
            .trace
            .dropped
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(broker.shared.registry.len(), 0);
}

#[tokio::test]
async fn fitting_packets_complete_with_the_declared_limit() {
    let broker = TestBroker::start(Duration::from_secs(2)).await;
    let mut peer = broker.open(connect("fits", b"initial", 64)).await;
    peer.challenge(b"challenge-1").await;
    peer.respond(b"response-1").await;
    peer.challenge(b"challenge-2").await;
    peer.respond(b"response-2").await;
    assert!(matches!(peer.recv().await, Packet::Connack(ack) if ack.reason == ReasonCode::Success));
}
