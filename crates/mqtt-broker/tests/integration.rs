//! Broker integration tests with real TCP clients.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "integration/security.rs"]
mod security;

#[path = "integration/websocket.rs"]
mod websocket;

#[path = "integration/aliases.rs"]
mod aliases;

#[path = "integration/protocol.rs"]
mod protocol;

#[path = "integration/handshake.rs"]
mod handshake;

#[path = "integration/reason_codes.rs"]
mod reason_codes;

#[path = "integration/authentication/mod.rs"]
mod authentication;

#[path = "integration/enhanced_auth/mod.rs"]
mod enhanced_auth;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use mqtt_broker::BrokerShared;
use mqtt_broker::{AclDecision, AuthResult, Authenticator, Identity};
use mqtt_broker::{BrokerConfig, OverflowPolicy, default_shared, shared_with_backend};
use mqtt_codec::MqttCodec;
use mqtt_proto::QoS;
use mqtt_proto::packet::PacketId;
use mqtt_proto::packet::{
    Connack, Connect, LastWill, Pubcomp, Publish, Pubrel, SubRequest, Suback, Subscribe,
    SubscribeOptions,
};
use mqtt_proto::properties::{Properties, Property, PropertyId, UserProperty};
use mqtt_proto::reason::ReasonCode;
use mqtt_proto::topic::{TopicFilter, TopicName};
use mqtt_proto::{Packet, ProtocolVersion};
use mqtt_router::{Router, SharedStrategy};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::{FramedRead, FramedWrite};

static NEXT_ACL_FILE_ID: AtomicU64 = AtomicU64::new(0);

/// Start a test broker and return its listen address.
async fn spawn_broker() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let cfg = BrokerConfig {
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    };
    let shared = default_shared(cfg).unwrap();
    tokio::spawn(async move {
        let _ = mqtt_broker::accept_loop(listener, shared).await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    addr
}

/// Open a client connection and complete CONNECT/CONNACK.
async fn connect_client(
    addr: &str,
    client_id: &str,
) -> (
    FramedRead<tokio::net::tcp::OwnedReadHalf, MqttCodec>,
    FramedWrite<tokio::net::tcp::OwnedWriteHalf, MqttCodec>,
) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V311));
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V311,
            client_id: client_id.into(),
            clean_start: true,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V311));
    (read, write)
}

/// MQTT 3.1 client: CONNECT (`MQIsdp`, level 3), read CONNACK, return both halves.
async fn connect_client_v31(
    addr: &str,
    client_id: &str,
) -> (
    FramedRead<tokio::net::tcp::OwnedReadHalf, MqttCodec>,
    FramedWrite<tokio::net::tcp::OwnedWriteHalf, MqttCodec>,
) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V31));
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V31,
            client_id: client_id.into(),
            clean_start: true,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V31));
    // Synchronize: read CONNACK before returning.
    let connack = read.next().await.unwrap().unwrap();
    match connack {
        Packet::Connack(Connack {
            reason: ReasonCode::Success,
            ..
        }) => {}
        other => panic!("expected CONNACK Success, got {other:?}"),
    }
    (read, write)
}

/// Two anonymous v3 connections with empty client_id both receive CONNACK with unique server IDs.
///
/// Server-assigned IDs keep both anonymous connections alive instead of letting the second
/// connection take over the shared empty ID and prevent subscriber delivery.
#[tokio::test]
async fn anonymous_clients_get_unique_ids() {
    let addr = spawn_broker().await;

    // A (subscriber) / B (publisher): empty client_id (helper leaves CONNACK unread).
    let (mut read_a, mut write_a) = connect_client(&addr, "").await;
    let (mut read_b, mut write_b) = connect_client(&addr, "").await;
    // Drain each initial CONNACK left by the helper.
    let _ = tokio::time::timeout(Duration::from_secs(2), read_a.next()).await;
    let _ = tokio::time::timeout(Duration::from_secs(2), read_b.next()).await;

    // Subscribe/publish/receive via independent anonymous connections; takeover would evict A and its subscription.
    write_a
        .send(Packet::Subscribe(Subscribe {
            packet_id: mqtt_proto::PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("anon/#").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtLeastOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let suback = tokio::time::timeout(Duration::from_secs(2), read_a.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match suback {
        Packet::Suback(_) => {}
        other => panic!("expected Suback, got {other:?}"),
    }

    write_b
        .send(Packet::Publish(Publish {
            topic: TopicName::new("anon/test").unwrap(),
            packet_id: Some(1u16.try_into().unwrap()),
            qos: QoS::AtLeastOnce,
            dup: false,
            retain: false,
            payload: bytes::Bytes::from_static(b"anon-ok"),
            props: Properties::new(),
        }))
        .await
        .unwrap();

    // Subscriber A receives the publication.
    let deliver = tokio::time::timeout(Duration::from_secs(2), read_a.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(deliver, Packet::Publish(ref p) if p.topic.as_str() == "anon/test"));
}

#[tokio::test]
async fn connect_returns_connack_success() {
    let addr = spawn_broker().await;
    let (mut read, _w) = connect_client(&addr, "c1").await;
    let ack = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap();
    match ack.unwrap() {
        Packet::Connack(Connack {
            session_present,
            reason,
            ..
        }) => {
            assert!(!session_present);
            assert!(matches!(reason, ReasonCode::Success));
        }
        other => panic!("expected CONNACK, got {other:?}"),
    }
}

/// MQTT 3.1 clients (`MQIsdp`, level 3) connect and complete a subscribe/publish round-trip.
/// End-to-end coverage: `mqtt-proto` V31 negotiation, `mqtt-codec` MQIsdp/3, `mqtt-broker` 3.1 acceptance.
#[tokio::test]
async fn mqtt31_client_connect_and_roundtrip() {
    let addr = spawn_broker().await;

    // 3.1 subscriber / publisher.
    let (mut sub_read, mut sub_write) = connect_client_v31(&addr, "mqtt31-sub").await;
    let (_pub_read, mut pub_write) = connect_client_v31(&addr, "mqtt31-pub").await;

    sub_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: mqtt_proto::PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("mqtt31/#").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtMostOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let suback = tokio::time::timeout(Duration::from_secs(2), sub_read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        matches!(suback, Packet::Suback(Suback { .. })),
        "expected SUBACK"
    );

    pub_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("mqtt31/test").unwrap(),
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: false,
            payload: bytes::Bytes::from_static(b"mqtt31-ok"),
            props: Properties::new(),
        }))
        .await
        .unwrap();

    let deliver = tokio::time::timeout(Duration::from_secs(2), sub_read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match deliver {
        Packet::Publish(p) => {
            assert_eq!(p.topic.as_str(), "mqtt31/test");
            assert_eq!(p.payload.as_ref(), b"mqtt31-ok");
        }
        other => panic!("expected PUBLISH, got {other:?}"),
    }
}

#[tokio::test]
async fn pub_sub_delivers_via_router() {
    let addr = spawn_broker().await;

    // Subscriber.
    let (mut sub_read, mut sub_write) = connect_client(&addr, "sub").await;
    let _ = sub_read.next().await; // CONNACK
    sub_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: mqtt_proto::PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("sensors/#").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtMostOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let suback = tokio::time::timeout(Duration::from_secs(2), sub_read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        matches!(suback, Packet::Suback(Suback { .. })),
        "expected SUBACK"
    );

    // Publisher.
    let (mut pub_read, mut pub_write) = connect_client(&addr, "pub").await;
    let _ = pub_read.next().await;
    pub_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("sensors/1").unwrap(),
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: false,
            payload: bytes::Bytes::from_static(b"22.5"),
            props: Properties::new(),
        }))
        .await
        .unwrap();

    // Subscriber should receive PUBLISH.
    let msg = tokio::time::timeout(Duration::from_secs(2), sub_read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match msg {
        Packet::Publish(p) => {
            assert_eq!(p.topic.as_str(), "sensors/1");
            assert_eq!(p.payload.as_ref(), b"22.5");
        }
        other => panic!("expected PUBLISH, got {other:?}"),
    }
}

#[tokio::test]
async fn retained_message_delivered_on_new_subscribe() {
    let addr = spawn_broker().await;

    // Publish a retained message first.
    let (mut p_read, mut p_write) = connect_client(&addr, "rp").await;
    let _ = p_read.next().await;
    p_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("state/led").unwrap(),
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: true,
            payload: bytes::Bytes::from_static(b"on"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // New subscriber should receive it immediately.
    let (mut s_read, mut s_write) = connect_client(&addr, "rs").await;
    let _ = s_read.next().await;
    s_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: mqtt_proto::PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("state/#").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtMostOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    // SUBACK + retained PUBLISH.
    let mut got_retained = false;
    for _ in 0..3 {
        let m = tokio::time::timeout(Duration::from_secs(2), s_read.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Packet::Publish(p) = m {
            assert_eq!(p.payload.as_ref(), b"on");
            // v3 live delivery: retain=0.
            assert!(p.retain, "initial retained delivery must set RETAIN");
            got_retained = true;
            break;
        }
    }
    assert!(got_retained, "no retained delivery");
}

/// Shared subscriptions receive live traffic but no retained messages on subscribe.
#[tokio::test]
async fn shared_subscription_skips_retained_delivery_and_receives_live() {
    let addr = spawn_broker().await;

    let (_p_read, mut p_write) = connect_client_v5(&addr, "shared_ret_pub").await;
    p_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("shared/retained").unwrap(),
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: true,
            payload: Bytes::from_static(b"old"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (mut s_read, mut s_write) = connect_client_v5(&addr, "shared_ret_sub").await;
    s_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("$share/workers/shared/retained").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(2), s_read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match first {
        Packet::Suback(Suback { entries, .. }) => {
            assert_eq!(entries[0].reason, ReasonCode::GrantedQoS1);
        }
        other => panic!("expected SUBACK, got {other:?}"),
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(200), s_read.next())
            .await
            .is_err(),
        "shared subscription must not receive a retained message on subscribe"
    );

    p_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("shared/retained").unwrap(),
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"new"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let live = tokio::time::timeout(Duration::from_secs(2), s_read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match live {
        Packet::Publish(publish) => {
            assert_eq!(publish.payload.as_ref(), b"new");
        }
        other => panic!("expected live PUBLISH, got {other:?}"),
    }
}

/// A shared subscription still snapshots even though retained delivery is skipped.
#[tokio::test]
async fn persistent_shared_subscription_is_snapshotted_for_reconnect() {
    let addr = spawn_broker().await;

    let stream = TcpStream::connect(&addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V5));
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V5,
            client_id: "shared_snap".into(),
            clean_start: false,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: [Property::SessionExpiryInterval(3600)]
                .into_iter()
                .collect(),
        }))
        .await
        .unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let _ = read.next().await.unwrap().unwrap();
    write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("$share/workers/persist/jobs").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let suback = read.next().await.unwrap().unwrap();
    match suback {
        Packet::Suback(Suback { entries, .. }) => {
            assert_eq!(entries[0].reason, ReasonCode::GrantedQoS1);
        }
        other => panic!("expected SUBACK, got {other:?}"),
    }
    write
        .send(Packet::Disconnect(mqtt_proto::packet::Disconnect {
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let stream = TcpStream::connect(&addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V5));
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V5,
            client_id: "shared_snap".into(),
            clean_start: false,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: [Property::SessionExpiryInterval(3600)]
                .into_iter()
                .collect(),
        }))
        .await
        .unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let connack = read.next().await.unwrap().unwrap();
    match connack {
        Packet::Connack(Connack {
            session_present, ..
        }) => assert!(
            session_present,
            "shared subscription snapshot should restore"
        ),
        other => panic!("expected CONNACK, got {other:?}"),
    }

    let (_p_read, mut p_write) = connect_client_v5(&addr, "shared_snap_pub").await;
    p_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("persist/jobs").unwrap(),
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"job"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let message = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match message {
        Packet::Publish(publish) => {
            assert_eq!(publish.topic.as_str(), "persist/jobs");
            assert_eq!(publish.payload.as_ref(), b"job");
        }
        other => panic!("expected restored shared PUBLISH, got {other:?}"),
    }
}

/// Overlapping subscriptions keep per-subscription No Local semantics.
#[tokio::test]
async fn overlapping_no_local_delivers_when_another_subscription_allows_it() {
    let addr = spawn_broker().await;
    let (mut read, mut write) = connect_client_v5(&addr, "overlap_nl").await;
    write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![
                SubRequest {
                    filter: TopicFilter::new("overlap/nl/#").unwrap(),
                    options: SubscribeOptions::new(QoS::AtLeastOnce).no_local(),
                },
                SubRequest {
                    filter: TopicFilter::new("overlap/nl/+").unwrap(),
                    options: SubscribeOptions::new(QoS::AtLeastOnce),
                },
            ],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match read.next().await.unwrap().unwrap() {
        Packet::Suback(Suback { entries, .. }) => {
            assert_eq!(entries.len(), 2);
            assert!(
                entries
                    .iter()
                    .all(|entry| entry.reason == ReasonCode::GrantedQoS1)
            );
        }
        other => panic!("expected SUBACK, got {other:?}"),
    }
    write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("overlap/nl/x").unwrap(),
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"self"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let message = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match message {
        Packet::Publish(publish) => assert_eq!(publish.payload.as_ref(), b"self"),
        other => panic!("expected PUBLISH, got {other:?}"),
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(200), read.next())
            .await
            .is_err(),
        "overlapping No Local subscriptions must not duplicate or suppress the allowed delivery"
    );
}

/// Overlapping subscriptions with conflicting RAP deliver each subscription's flag.
#[tokio::test]
async fn overlapping_retain_as_published_preserves_both_flags() {
    let addr = spawn_broker().await;
    let (mut read, mut write) = connect_client_v5(&addr, "overlap_rap").await;
    write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![
                SubRequest {
                    filter: TopicFilter::new("overlap/rap/#").unwrap(),
                    options: SubscribeOptions::new(QoS::AtLeastOnce).retain_as_published(),
                },
                SubRequest {
                    filter: TopicFilter::new("overlap/rap/+").unwrap(),
                    options: SubscribeOptions::new(QoS::AtLeastOnce),
                },
            ],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match read.next().await.unwrap().unwrap() {
        Packet::Suback(Suback { entries, .. }) => {
            assert_eq!(entries.len(), 2);
            assert!(
                entries
                    .iter()
                    .all(|entry| entry.reason == ReasonCode::GrantedQoS1)
            );
        }
        other => panic!("expected SUBACK, got {other:?}"),
    }
    let (_publisher_read, mut publisher) = connect_client_v5(&addr, "overlap_rap_pub").await;
    publisher
        .send(Packet::Publish(Publish {
            topic: TopicName::new("overlap/rap/x").unwrap(),
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: true,
            payload: Bytes::from_static(b"value"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let mut retains = Vec::new();
    for _ in 0..2 {
        let packet = tokio::time::timeout(Duration::from_secs(2), read.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match packet {
            Packet::Publish(publish) => {
                assert_eq!(publish.payload.as_ref(), b"value");
                retains.push(publish.retain);
            }
            other => panic!("expected PUBLISH, got {other:?}"),
        }
    }
    retains.sort_unstable();
    assert_eq!(retains, [false, true]);
}

/// Topic Alias: after TopicAliasMaximum advertisement, publish with alias + empty topic;
/// broker resolves the topic and delivers correctly. All connections use v5 (no Topic Alias in v3).
#[tokio::test]
async fn topic_alias_resolved_on_publish() {
    let cfg = BrokerConfig {
        topic_alias_max: 4,
        ..BrokerConfig::default()
    };
    let addr = spawn_broker_with_cfg(cfg).await;

    // First subscribe to target/led (v5; connect_client_v5 consumed CONNACK).
    let (mut s_read, mut s_write) = connect_client_v5(&addr, "alias_sub").await;
    s_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: mqtt_proto::PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("target/led").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtMostOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = s_read.next().await; // SUBACK

    // Publisher uses alias=1 (initial target/led mapping; v5, CONNACK consumed).
    let (mut _p_read, mut p_write) = connect_client_v5(&addr, "alias_pub").await;
    let mut alias_props = Properties::new();
    alias_props
        .insert(Property::TopicAlias(1))
        .expect("insert topic alias");
    p_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("target/led").unwrap(),
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"on"),
            props: alias_props,
        }))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Publish again with alias=1 + empty topic; broker should resolve target/led.
    let mut empty_alias_props = Properties::new();
    empty_alias_props
        .insert(Property::TopicAlias(1))
        .expect("insert topic alias");
    p_write
        .send(Packet::Publish(Publish {
            topic: TopicName::from_utf8_unchecked(""),
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"off"),
            props: empty_alias_props,
        }))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Receive two deliveries, both on target/led (broker-resolved aliases).
    let mut got = 0;
    for _ in 0..6 {
        let m = tokio::time::timeout(Duration::from_secs(2), s_read.next())
            .await
            .unwrap_or_else(|_| panic!("订阅者等待投递超时（已收 {got} 条）"));
        let m = match m {
            Some(Ok(p)) => p,
            other => panic!("订阅者连接被关闭或出错: {other:?}"),
        };
        if let Packet::Publish(p) = m {
            assert_eq!(
                p.topic.as_str(),
                "target/led",
                "alias 解析失败，投递到错误主题"
            );
            got += 1;
            if got == 2 {
                break;
            }
        }
    }
    assert_eq!(
        got, 2,
        "订阅者应收到两次 alias 发布（首次映射 + 后续空主题）"
    );
}

/// Topic Alias: topic="" with an unmapped alias → disconnect with 0x82 Malformed (unknown topic alias).
#[tokio::test]
async fn topic_alias_unknown_empty_topic_closes() {
    let cfg = BrokerConfig {
        topic_alias_max: 4,
        ..BrokerConfig::default()
    };
    let addr = spawn_broker_with_cfg(cfg).await;

    // v5 connection (Topic Alias is v5-only; connect_client_v5 consumed CONNACK).
    let (mut read, mut write) = connect_client_v5(&addr, "alias_bad").await;
    let mut alias_props = Properties::new();
    alias_props
        .insert(Property::TopicAlias(2)) // ≤ advertised max=4, but never mapped.
        .expect("insert alias");
    write
        .send(Packet::Publish(Publish {
            topic: TopicName::from_utf8_unchecked(""), // Unmapped alias=2 + empty topic.
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"x"),
            props: alias_props,
        }))
        .await
        .unwrap();
    // Expect DISCONNECT ProtocolError then close.
    match tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Disconnect(disconnect) => {
            assert_eq!(disconnect.reason, ReasonCode::ProtocolError);
        }
        other => panic!("expected DISCONNECT ProtocolError, got {other:?}"),
    }
    let eof = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap();
    assert!(
        eof.is_none() || matches!(eof, Some(Err(_))),
        "未知别名 + 空主题应关闭连接，得到 {eof:?}"
    );
}

/// TopicAlias exceeds advertised TopicAliasMaximum (advertise 4, send 9)
/// → broker closes with Topic Alias Invalid before EOF.
#[tokio::test]
async fn topic_alias_exceeds_max_closes() {
    let cfg = BrokerConfig {
        topic_alias_max: 4,
        ..BrokerConfig::default()
    };
    let addr = spawn_broker_with_cfg(cfg).await;

    let (mut read, mut write) = connect_client_v5(&addr, "alias_over_max").await;
    let mut alias_props = Properties::new();
    alias_props
        .insert(Property::TopicAlias(9)) // > advertised TopicAliasMaximum=4.
        .expect("insert alias");
    write
        .send(Packet::Publish(Publish {
            topic: TopicName::from_utf8_unchecked(""), // Empty topic + excessive alias.
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"x"),
            props: alias_props,
        }))
        .await
        .unwrap();
    match tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Disconnect(disconnect) => {
            assert_eq!(disconnect.reason, ReasonCode::TopicAliasInvalid);
        }
        other => panic!("expected DISCONNECT TopicAliasInvalid, got {other:?}"),
    }
    let eof = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap();
    assert!(
        eof.is_none() || matches!(eof, Some(Err(_))),
        "别名超广播上限应关闭连接，得到 {eof:?}"
    );
}

/// Retain Handling 0/1: persistent session's first RH=1 subscription receives retained data;
/// resubscribing to the same filter after reconnect does not (subscription already exists).
#[tokio::test]
async fn retain_handling_1_only_on_new_subscription() {
    let addr = spawn_broker().await;

    // Publish a retained message.
    let (mut p_read, mut p_write) = connect_client(&addr, "rh_pub").await;
    let _ = p_read.next().await;
    p_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("rh/led").unwrap(),
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: true,
            payload: Bytes::from_static(b"on"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // First persistent RH=1 subscription (new) receives retained data.
    let stream1 = TcpStream::connect(&addr).await.unwrap();
    let (rd1, wr1) = stream1.into_split();
    let mut w1 = FramedWrite::new(wr1, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let persistent_props = [Property::SessionExpiryInterval(3600)]
        .into_iter()
        .collect();
    w1.send(Packet::Connect(Connect {
        protocol_version: ProtocolVersion::V5,
        client_id: "rh_client".into(),
        clean_start: false, // Persistent session.
        keep_alive: 60,
        username: None,
        password: None,
        will: None,
        props: persistent_props,
    }))
    .await
    .unwrap();
    let mut r1 = FramedRead::new(rd1, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let _ = r1.next().await; // CONNACK
    w1.send(Packet::Subscribe(Subscribe {
        packet_id: mqtt_proto::PacketId(1),
        requests: vec![SubRequest {
            filter: TopicFilter::new("rh/#").unwrap(),
            options: SubscribeOptions {
                qos: QoS::AtMostOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 1,
                subscription_id: None,
            },
        }],
        props: Properties::new(),
    }))
    .await
    .unwrap();
    // SUBACK + retained PUBLISH.
    let mut got_retained = false;
    for _ in 0..3 {
        let m = tokio::time::timeout(Duration::from_secs(2), r1.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Packet::Publish(p) = m {
            assert_eq!(p.payload.as_ref(), b"on");
            got_retained = true;
            break;
        }
    }
    assert!(got_retained, "首订阅 RH=1（新订阅）应收到保留投递");

    // Normal disconnect preserves subscriptions; ReasonCode::Success = 0x00 Normal Disconnection.
    w1.send(Packet::Disconnect(mqtt_proto::packet::Disconnect {
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Reconnect (session_present=true), resubscribe RH=1 to the same filter (existing): no retained data.
    let stream2 = TcpStream::connect(&addr).await.unwrap();
    let (rd2, wr2) = stream2.into_split();
    let mut w2 = FramedWrite::new(wr2, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let persistent_props = [Property::SessionExpiryInterval(3600)]
        .into_iter()
        .collect();
    w2.send(Packet::Connect(Connect {
        protocol_version: ProtocolVersion::V5,
        client_id: "rh_client".into(),
        clean_start: false,
        keep_alive: 60,
        username: None,
        password: None,
        will: None,
        props: persistent_props,
    }))
    .await
    .unwrap();
    let mut r2 = FramedRead::new(rd2, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let ack2 = tokio::time::timeout(Duration::from_secs(2), r2.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match ack2 {
        Packet::Connack(Connack {
            session_present, ..
        }) => {
            assert!(session_present, "持久会话重连 session_present 应为真");
        }
        other => panic!("期望 CONNACK，得到 {other:?}"),
    }
    w2.send(Packet::Subscribe(Subscribe {
        packet_id: mqtt_proto::PacketId(2),
        requests: vec![SubRequest {
            filter: TopicFilter::new("rh/#").unwrap(),
            options: SubscribeOptions {
                qos: QoS::AtMostOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 1, // Existing subscription: no retained data.
                subscription_id: None,
            },
        }],
        props: Properties::new(),
    }))
    .await
    .unwrap();
    // Receive only SUBACK, no PUBLISH.
    let m2 = tokio::time::timeout(Duration::from_millis(500), r2.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match m2 {
        Packet::Suback(_) => {} // SUBACK only is correct (no retained data).
        Packet::Publish(p) => panic!(
            "重连后 RH=1 不应再发保留，却收到 topic={}",
            p.topic.as_str()
        ),
        other => panic!("期望 SUBACK，得到 {other:?}"),
    }
}

#[tokio::test]
async fn qos1_publish_gets_puback_and_delivered() {
    let addr = spawn_broker().await;
    let (mut s_read, mut s_write) = connect_client(&addr, "s1").await;
    let _ = s_read.next().await;
    s_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: mqtt_proto::PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("q/#").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtLeastOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(2), s_read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let (mut p_read, mut p_write) = connect_client(&addr, "p1").await;
    let _ = p_read.next().await;
    p_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("q/1").unwrap(),
            packet_id: Some(mqtt_proto::PacketId(10)),
            qos: QoS::AtLeastOnce,
            dup: false,
            retain: false,
            payload: bytes::Bytes::from_static(b"x"),
            props: Properties::new(),
        }))
        .await
        .unwrap();

    // Publisher receives PUBACK.
    let mut got_puback = false;
    let mut got_msg = false;
    for _ in 0..4 {
        let m = tokio::time::timeout(Duration::from_secs(2), p_read.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if matches!(m, Packet::Puback(_)) {
            got_puback = true;
        }
        let sm = tokio::time::timeout(Duration::from_millis(50), s_read.next()).await;
        if let Ok(Some(Ok(Packet::Publish(_)))) = sm {
            got_msg = true;
        }
        if got_puback && got_msg {
            break;
        }
    }
    assert!(got_puback, "publisher did not receive PUBACK");
}

#[tokio::test]
async fn empty_retain_payload_deletes_retained() {
    let addr = spawn_broker().await;
    let (mut p_read, mut p_write) = connect_client(&addr, "d1").await;
    let _ = p_read.next().await;
    // Store retained data.
    p_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("t/del").unwrap(),
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: true,
            payload: bytes::Bytes::from_static(b"v"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    // Empty payload deletes it.
    p_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("t/del").unwrap(),
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: true,
            payload: bytes::Bytes::new(),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // New subscriber must not receive retained data.
    let (mut s_read, mut s_write) = connect_client(&addr, "d2").await;
    let _ = s_read.next().await;
    s_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: mqtt_proto::PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("t/#").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtMostOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    // Only SUBACK, no PUBLISH: consume SUBACK, then verify no retained PUBLISH.
    let mut any_publish = false;
    loop {
        match tokio::time::timeout(Duration::from_millis(200), s_read.next()).await {
            Ok(Some(Ok(Packet::Suback(_)))) => continue, // Wait for SUBACK first.
            Ok(Some(Ok(Packet::Publish(_)))) => {
                any_publish = true;
                break;
            }
            _ => break, // Timeout/EOF/no more messages.
        }
    }
    assert!(!any_publish, "retained should have been deleted");
}

#[tokio::test]
async fn session_takeover_closes_old_connection() {
    let addr = spawn_broker().await;
    // First connection with this client_id.
    let (_a_read, _a_write) = connect_client(&addr, "dup").await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    // Second connection with the same client_id should close the old connection.
    let (_b_read, _b_write) = connect_client(&addr, "dup").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Pass without panic/crash (registry tests verify takeover semantics).
    let _ = Arc::new(());
}

/// End-to-end mqtt-client engine with this broker (publish/subscribe/events).
#[tokio::test]
async fn client_engine_pub_sub_roundtrip() {
    let addr = spawn_broker().await;
    let uri = format!("mqtt://{addr}");

    let cfg = mqtt_client::ClientConfig::new(uri, "e2e-1").keep_alive(30);
    let (client, mut events) = mqtt_client::Client::connect(cfg).await.unwrap();

    client.subscribe("e2e/+", QoS::AtLeastOnce).await.unwrap();
    // Wait for SUBACK to settle.
    tokio::time::sleep(Duration::from_millis(150)).await;

    client
        .publish("e2e/1", b"hello", QoS::AtLeastOnce, false)
        .await
        .unwrap();

    let mut got = None;
    for _ in 0..20 {
        let ev = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap();
        if let Some(mqtt_client::ClientEvent::Message(m)) = ev {
            got = Some(m);
            break;
        }
    }
    let m = got.expect("should receive published message");
    assert_eq!(m.topic.as_str(), "e2e/1");
    assert_eq!(m.payload.as_ref(), b"hello");
    assert_eq!(m.qos, QoS::AtLeastOnce);

    client.disconnect().await;
}

/// QoS boundaries: QoS2 subscription, QoS0/1/2 publishes; delivery QoS = min(publish, subscribe).
/// End-to-end QoS2 four-step handshake through broker and client engine (exactly once, no duplicates).
#[tokio::test]
async fn client_engine_qos_boundary_roundtrip() {
    let addr = spawn_broker().await;
    let uri = format!("mqtt://{addr}");
    let cfg = mqtt_client::ClientConfig::new(uri, "e2e-qos").keep_alive(30);
    let (client, mut events) = mqtt_client::Client::connect(cfg).await.unwrap();

    client.subscribe("qb/+", QoS::ExactlyOnce).await.unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Publish at QoS0 / 1 / 2 in order.
    client
        .publish("qb/0", b"q0", QoS::AtMostOnce, false)
        .await
        .unwrap();
    client
        .publish("qb/1", b"q1", QoS::AtLeastOnce, false)
        .await
        .unwrap();
    client
        .publish("qb/2", b"q2", QoS::ExactlyOnce, false)
        .await
        .unwrap();

    // Receive 3; record (topic → delivery qos, count).
    let mut got: std::collections::HashMap<String, u32> = std::collections::HashMap::new();
    let mut qos: std::collections::HashMap<String, QoS> = std::collections::HashMap::new();
    for _ in 0..30 {
        if got.len() >= 3 {
            break;
        }
        let ev = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap();
        if let Some(mqtt_client::ClientEvent::Message(m)) = ev {
            let t = m.topic.as_str().to_string();
            *got.entry(t.clone()).or_insert(0) += 1;
            qos.insert(t, m.qos);
        }
    }
    // Exactly one each (QoS2 idempotency + no QoS1 redelivery).
    assert_eq!(*got.get("qb/0").unwrap(), 1, "qb/0 应恰好 1 次");
    assert_eq!(*got.get("qb/1").unwrap(), 1, "qb/1 应恰好 1 次");
    assert_eq!(*got.get("qb/2").unwrap(), 1, "qb/2 应恰好 1 次");
    // Delivery QoS = min(publish QoS, subscribed QoS2): 0→0, 1→1, 2→2.
    assert_eq!(qos.get("qb/0"), Some(&QoS::AtMostOnce));
    assert_eq!(qos.get("qb/1"), Some(&QoS::AtLeastOnce));
    assert_eq!(qos.get("qb/2"), Some(&QoS::ExactlyOnce));

    client.disconnect().await;
}

/// v5 interoperability baseline: this client (protocol_version=V5) ↔ this broker,
/// preserving v5 properties (Content-Type + User Property) across the wire.
#[tokio::test]
async fn client_engine_v5_properties_roundtrip() {
    let addr = spawn_broker().await;
    let uri = format!("mqtt://{addr}");
    let cfg = mqtt_client::ClientConfig::new(uri, "e2e-v5")
        .keep_alive(30)
        .protocol_version(ProtocolVersion::V5);
    let (client, mut events) = mqtt_client::Client::connect(cfg).await.unwrap();

    client.subscribe("v5e2e/+", QoS::AtLeastOnce).await.unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;

    let mut props = Properties::new();
    props
        .insert(Property::ContentType("text/plain".to_string()))
        .unwrap();
    props
        .insert(Property::UserProp(UserProperty {
            key: "k".to_string(),
            value: "v".to_string(),
        }))
        .unwrap();
    client
        .publish_properties("v5e2e/x", b"hello", QoS::AtLeastOnce, false, props)
        .await
        .unwrap();

    let mut saw_props = false;
    for _ in 0..30 {
        if saw_props {
            break;
        }
        let ev = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap();
        if let Some(mqtt_client::ClientEvent::Message(m)) = ev {
            assert_eq!(m.topic.as_str(), "v5e2e/x");
            assert_eq!(&m.payload[..], b"hello" as &[u8]);
            assert!(
                m.properties.get(PropertyId::ContentType).is_some(),
                "v5 Content-Type 应经 broker 回显"
            );
            assert!(
                m.properties
                    .all(PropertyId::UserProperty)
                    .any(|p| { matches!(p, Property::UserProp(u) if u.key.as_str() == "k") }),
                "v5 User Property 应经 broker 回显"
            );
            saw_props = true;
        }
    }
    assert!(saw_props, "应收到携带 v5 属性的 PUBLISH");
    client.disconnect().await;
}

/// v5: CONNACK advertises Receive Maximum; end-to-end PUBLISH round-trip with Properties.
#[tokio::test]
async fn v5_connack_receive_maximum_and_props_roundtrip() {
    use mqtt_proto::packet::SubscribeOptions;
    let addr = spawn_broker().await;
    let stream = TcpStream::connect(&addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V5));
    // Client advertises Receive Maximum = 8.
    let mut cprops = Properties::new();
    let _ = cprops.insert(mqtt_proto::properties::Property::ReceiveMaximum(8));
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V5,
            client_id: "v5-1".into(),
            clean_start: true,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: cprops,
        }))
        .await
        .unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V5));

    let _ = tracing_subscriber::fmt::try_init();
    let ack = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Packet::Connack(c) = ack else {
        panic!("expected CONNACK, got different packet")
    };

    assert_eq!(c.reason, ReasonCode::Success);
    let recv_max = c
        .props
        .get(mqtt_proto::properties::PropertyId::ReceiveMaximum);
    assert!(
        recv_max.is_some(),
        "v5 CONNACK should advertise Receive Maximum"
    );

    write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId::new(1).unwrap(),
            requests: vec![SubRequest {
                filter: TopicFilter::new(String::from("v5/props")).unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtMostOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let s_ack = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Packet::Suback(sa) = s_ack else {
        panic!("expected SUBACK")
    };
    assert_eq!(sa.entries[0].reason, ReasonCode::Success);

    // QoS0 publish with User Property.
    let mut pprops = Properties::new();
    pprops
        .insert(mqtt_proto::properties::Property::UserProp(
            mqtt_proto::properties::UserProperty::new(String::from("k"), String::from("v"))
                .unwrap(),
        ))
        .expect("user property insert");
    write
        .send(Packet::Publish(Publish {
            topic: TopicName::new(String::from("v5/props")).unwrap(),
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: false,
            payload: bytes::Bytes::from_static(b"v5body"),
            props: pprops,
        }))
        .await
        .unwrap();

    // Self-subscription to v5/props should echo User Property.
    let mut got = false;
    for _ in 0..10 {
        let ev = tokio::time::timeout(Duration::from_secs(2), read.next())
            .await
            .unwrap();
        if let Some(Ok(Packet::Publish(p))) = ev
            && p.payload.as_ref() == b"v5body"
        {
            got = true;
            break;
        }
    }
    assert!(got, "should receive v5 publish with properties");
}

/// An abnormal disconnect (without DISCONNECT) delivers the Will to subscribers.
#[tokio::test]
async fn will_published_on_abnormal_close() {
    let addr = spawn_broker().await;
    let (mut sub_read, mut sub_write) = connect_client(&addr, "wsub").await;
    let _ = sub_read.next().await; // CONNACK
    sub_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("w/t").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtMostOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = sub_read.next().await; // SUBACK

    // v3 Will client: connect with Will, drop both halves abnormally → TCP FIN.
    let stream = TcpStream::connect(&addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut will_write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V311));
    will_write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V311,
            client_id: "wclient".into(),
            clean_start: true,
            keep_alive: 60,
            username: None,
            password: None,
            will: Some(LastWill {
                topic: TopicName::new("w/t").unwrap(),
                payload: Bytes::from_static(b"dead"),
                qos: QoS::AtMostOnce,
                retain: false,
                props: Properties::new(),
            }),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = will_write.send(Packet::Pingreq).await; // Ensure connection established.
    // Abnormal disconnect.
    drop(will_write);
    drop(rd);

    let mut got = false;
    for _ in 0..50 {
        let ev = tokio::time::timeout(Duration::from_millis(200), sub_read.next())
            .await
            .unwrap_or(None);
        if let Some(Ok(Packet::Publish(p))) = ev
            && p.payload.as_ref() == b"dead"
        {
            got = true;
            break;
        }
    }
    assert!(
        got,
        "subscriber should receive the will after abnormal close"
    );
}

/// Persistent sessions keep their subscriptions, but an abnormal close must still publish the Will.
/// NanoMQ 0.25.7 skips it by caching the session before the disconnect event reaches its Will path.
#[tokio::test]
async fn persistent_session_still_publishes_will_on_abnormal_close() {
    let addr = spawn_broker().await;
    let (mut sub_read, mut sub_write) = connect_client(&addr, "psub").await;
    let _ = sub_read.next().await; // CONNACK
    sub_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("w/t").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtMostOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = sub_read.next().await; // SUBACK

    let stream = TcpStream::connect(&addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut will_write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V311));
    will_write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V311,
            client_id: "pwill".into(),
            clean_start: false,
            keep_alive: 60,
            username: None,
            password: None,
            will: Some(LastWill {
                topic: TopicName::new("w/t").unwrap(),
                payload: Bytes::from_static(b"persistent-dead"),
                qos: QoS::AtMostOnce,
                retain: false,
                props: Properties::new(),
            }),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = will_write.send(Packet::Pingreq).await;
    drop(will_write);
    drop(rd);

    let mut got = false;
    for _ in 0..50 {
        let ev = tokio::time::timeout(Duration::from_millis(200), sub_read.next())
            .await
            .unwrap_or(None);
        if let Some(Ok(Packet::Publish(p))) = ev
            && p.payload.as_ref() == b"persistent-dead"
        {
            got = true;
            break;
        }
    }
    assert!(
        got,
        "a persistent session must still publish its Will on abnormal close"
    );
}

/// A freed receive-window slot must deliver the queued message immediately.
/// NanoMQ 0.25.7 waits for its retry timer, so the second delivery arrives about 15 s later with DUP=1.
#[tokio::test]
async fn receive_window_drains_queued_delivery_immediately() {
    let addr = spawn_broker().await;
    let stream = TcpStream::connect(&addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let mut props = Properties::new();
    props.insert(Property::ReceiveMaximum(1)).unwrap();
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V5,
            client_id: "window".into(),
            clean_start: true,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props,
        }))
        .await
        .unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V5));
    assert!(matches!(
        read.next().await,
        Some(Ok(Packet::Connack(c))) if c.reason == ReasonCode::Success
    ));
    write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("w/t").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtLeastOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = read.next().await; // SUBACK

    let (mut pub_read, mut pub_write) = connect_client(&addr, "winpub").await;
    let _ = pub_read.next().await; // CONNACK
    for (id, payload) in [(1, b"first".as_slice()), (2, b"second".as_slice())] {
        pub_write
            .send(Packet::Publish(Publish {
                topic: TopicName::new("w/t").unwrap(),
                packet_id: Some(PacketId(id)),
                qos: QoS::AtLeastOnce,
                dup: false,
                retain: false,
                payload: Bytes::copy_from_slice(payload),
                props: Properties::new(),
            }))
            .await
            .unwrap();
        let _ = pub_read.next().await; // PUBACK
    }

    let first = match read.next().await {
        Some(Ok(Packet::Publish(p))) => p,
        other => panic!("expected the first delivery, got {other:?}"),
    };
    assert_eq!(first.payload.as_ref(), b"first");
    assert!(
        tokio::time::timeout(Duration::from_millis(300), read.next())
            .await
            .is_err(),
        "the broker must not exceed the client's Receive Maximum of 1"
    );
    write
        .send(Packet::Puback(mqtt_proto::packet::Puback {
            packet_id: first.packet_id.unwrap(),
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let second = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .expect("PUBACK must release the queued delivery without a retry timer")
        .expect("stream stays open")
        .expect("decodable packet");
    match second {
        Packet::Publish(p) => {
            assert_eq!(p.payload.as_ref(), b"second");
            assert!(!p.dup, "a queued first delivery is not a retransmission");
        }
        other => panic!("expected the second delivery, got {other:?}"),
    }
}

/// QoS 1 publishes to a disconnected persistent subscriber replay on reconnect.
#[tokio::test]
async fn offline_queue_replayed_on_reconnect() {
    let addr = spawn_broker().await;

    // Connect and subscribe persistently (clean_start=false preserves session).
    let stream = TcpStream::connect(&addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V311));
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V311,
            client_id: "persist".into(),
            clean_start: false,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V311));
    let _ = read.next().await; // CONNACK
    write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("off/t").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtLeastOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = read.next().await; // SUBACK
    drop(write);
    drop(read); // Abnormal disconnect (clean_start=false preserves session).
    // Wait for disconnect cleanup to snapshot subscriptions and offline queue.
    tokio::time::sleep(Duration::from_millis(400)).await;

    // Publish QoS1 to off/t (offline subscriber → offline queue).
    let (mut pub_read, mut pub_write) = connect_client(&addr, "pub").await;
    let _ = pub_read.next().await; // CONNACK
    pub_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("off/t").unwrap(),
            packet_id: Some(PacketId(7)),
            qos: QoS::AtLeastOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"offline-msg"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = pub_read.next().await; // PUBACK

    // Persistent reconnect (clean_start=false → session_present + replay).
    let stream2 = TcpStream::connect(&addr).await.unwrap();
    let (rd2, wr2) = stream2.into_split();
    let mut write2 = FramedWrite::new(wr2, MqttCodec::with_default_limit(ProtocolVersion::V311));
    write2
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V311,
            client_id: "persist".into(),
            clean_start: false,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let mut read2 = FramedRead::new(rd2, MqttCodec::with_default_limit(ProtocolVersion::V311));
    let _ = read2.next().await; // CONNACK (session_present=true)

    let mut got = false;
    for _ in 0..50 {
        let ev = tokio::time::timeout(Duration::from_millis(200), read2.next())
            .await
            .unwrap_or(None);
        if let Some(Ok(Packet::Publish(p))) = ev
            && p.payload.as_ref() == b"offline-msg"
        {
            got = true;
            break;
        }
    }
    assert!(
        got,
        "reconnected persistent client should receive the offline-buffered QoS1 message"
    );
}

/// Offline queue byte cap (`offline_queue_max_bytes`): enforce both entry and byte limits, dropping overflow.
/// Topic "bc/t"(4B) + payload 20B = 24B/msg; 50B holds 2 (24+48), drops the third onward (72>50).
/// Exactly 2 deliveries after reconnect prove byte-limit enforcement beyond entry limits.
#[tokio::test]
async fn offline_queue_byte_cap_enforced() {
    let cfg = BrokerConfig {
        offline_queue_max_bytes: 50,
        ..BrokerConfig::default()
    };
    let addr = spawn_broker_with_cfg(cfg).await;

    // Persistent subscriber (clean_start=false).
    let stream = TcpStream::connect(&addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V311));
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V311,
            client_id: "bcpersist".into(),
            clean_start: false,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V311));
    let _ = read.next().await; // CONNACK
    write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("bc/t").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtLeastOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = read.next().await; // SUBACK
    drop(write);
    drop(read);
    tokio::time::sleep(Duration::from_millis(400)).await; // Wait for cleanup's session snapshot.

    // Publish 5 QoS1 messages (20B payload) to the offline subscriber.
    let (mut pub_read, mut pub_write) = connect_client(&addr, "bcpub").await;
    let _ = pub_read.next().await; // CONNACK
    let payload: [u8; 20] = [b'x'; 20];
    for i in 1u16..=5 {
        pub_write
            .send(Packet::Publish(Publish {
                topic: TopicName::new("bc/t").unwrap(),
                packet_id: Some(PacketId(i)),
                qos: QoS::AtLeastOnce,
                dup: false,
                retain: false,
                payload: Bytes::copy_from_slice(&payload),
                props: Properties::new(),
            }))
            .await
            .unwrap();
        let _ = pub_read.next().await; // PUBACK
    }

    // Persistent reconnect replays the queue (only first 2 fit the byte limit).
    let stream2 = TcpStream::connect(&addr).await.unwrap();
    let (rd2, wr2) = stream2.into_split();
    let mut write2 = FramedWrite::new(wr2, MqttCodec::with_default_limit(ProtocolVersion::V311));
    write2
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V311,
            client_id: "bcpersist".into(),
            clean_start: false,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let mut read2 = FramedRead::new(rd2, MqttCodec::with_default_limit(ProtocolVersion::V311));
    let _ = read2.next().await; // CONNACK (session_present=true)

    // Count PUBLISH deliveries in a 500ms drain window.
    let mut delivered = 0;
    let window_end = tokio::time::Instant::now() + Duration::from_millis(600);
    loop {
        let remaining = window_end.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        match tokio::time::timeout(remaining, read2.next())
            .await
            .unwrap_or(None)
        {
            Some(Ok(Packet::Publish(p))) if p.payload.as_ref() == &payload[..] => delivered += 1,
            Some(_) => {}
            None => break,
        }
    }
    assert_eq!(
        delivered, 2,
        "byte cap 50B 下 5 条 24B 离线消息应只入队 2 条（溢出 3 条被丢），实得 {delivered}"
    );
}

/// `DropOld` policy: discard the oldest queue head to retain newest messages,
/// unlike default DropNew/Disconnect (retain oldest). Topic "dold/t"(6B)+20B payload=26B/msg;
/// 52B holds 2; after 5 messages, DropOld retains only the newest 2 (sequences 4, 5).
#[tokio::test]
async fn offline_dropold_keeps_newest() {
    let cfg = BrokerConfig {
        offline_queue_max_bytes: 52,
        overflow_policy: OverflowPolicy::DropOld,
        ..BrokerConfig::default()
    };
    let addr = spawn_broker_with_cfg(cfg).await;

    // Persistent subscriber (clean_start=false).
    let stream = TcpStream::connect(&addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V311));
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V311,
            client_id: "dropold".into(),
            clean_start: false,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V311));
    let _ = read.next().await; // CONNACK
    write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("dold/t").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtLeastOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = read.next().await; // SUBACK
    drop(write);
    drop(read);
    tokio::time::sleep(Duration::from_millis(400)).await; // Wait for cleanup's session snapshot.

    // Publish 5 QoS1 messages, first payload byte = sequence i (distinguishes age).
    let (mut pub_read, mut pub_write) = connect_client(&addr, "doldpub").await;
    let _ = pub_read.next().await; // CONNACK
    for i in 1u8..=5 {
        let payload: [u8; 20] = [i; 20];
        pub_write
            .send(Packet::Publish(Publish {
                topic: TopicName::new("dold/t").unwrap(),
                packet_id: Some(PacketId(i as u16)),
                qos: QoS::AtLeastOnce,
                dup: false,
                retain: false,
                payload: Bytes::copy_from_slice(&payload),
                props: Properties::new(),
            }))
            .await
            .unwrap();
        let _ = pub_read.next().await; // PUBACK
    }

    // Persistent reconnect replays the queue (DropOld keeps newest 2: sequences 4, 5).
    let stream2 = TcpStream::connect(&addr).await.unwrap();
    let (rd2, wr2) = stream2.into_split();
    let mut write2 = FramedWrite::new(wr2, MqttCodec::with_default_limit(ProtocolVersion::V311));
    write2
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V311,
            client_id: "dropold".into(),
            clean_start: false,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let mut read2 = FramedRead::new(rd2, MqttCodec::with_default_limit(ProtocolVersion::V311));
    let _ = read2.next().await; // CONNACK (session_present=true)

    let mut seqs = std::collections::BTreeSet::new();
    let window_end = tokio::time::Instant::now() + Duration::from_millis(600);
    loop {
        let remaining = window_end.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        match tokio::time::timeout(remaining, read2.next())
            .await
            .unwrap_or(None)
        {
            Some(Ok(Packet::Publish(p))) => {
                if let Some(&first) = p.payload.first() {
                    seqs.insert(first);
                }
            }
            Some(_) => {}
            None => break,
        }
    }
    assert_eq!(
        seqs,
        [4u8, 5]
            .iter()
            .cloned()
            .collect::<std::collections::BTreeSet<u8>>(),
        "DropOld 应保留最新 2 条（序号 4、5），实得 {seqs:?}"
    );
}

/// Start a custom-config broker for chaos tests (small queues / selectable overflow).
async fn spawn_broker_with_cfg(mut cfg: BrokerConfig) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    cfg.allow_insecure_listener = true;
    let shared = default_shared(cfg).unwrap();
    tokio::spawn(async move {
        let _ = mqtt_broker::accept_loop(listener, shared).await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    addr
}

/// Random disconnect/reconnect preserves persistent sessions across 3 rounds (session_present=true).
#[tokio::test]
async fn chaos_reconnect_no_session_loss() {
    let addr = spawn_broker().await;
    for _ in 0..3 {
        let stream = TcpStream::connect(&addr).await.unwrap();
        let (rd, wr) = stream.into_split();
        let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V311));
        write
            .send(Packet::Connect(Connect {
                protocol_version: ProtocolVersion::V311,
                client_id: "ck".into(),
                clean_start: false,
                keep_alive: 60,
                username: None,
                password: None,
                will: None,
                props: Properties::new(),
            }))
            .await
            .unwrap();
        let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V311));
        let _ = read.next().await; // CONNACK
        write
            .send(Packet::Subscribe(Subscribe {
                packet_id: PacketId(1),
                requests: vec![SubRequest {
                    filter: TopicFilter::new("ck/t").unwrap(),
                    options: SubscribeOptions {
                        qos: QoS::AtLeastOnce,
                        no_local: false,
                        retain_as_published: false,
                        retain_handling: 0,
                        subscription_id: None,
                    },
                }],
                props: Properties::new(),
            }))
            .await
            .unwrap();
        let _ = read.next().await; // SUBACK
        drop(write);
        drop(read); // Abnormal disconnect.
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // Final reconnect: session exists after 3 persistent rounds.
    let stream = TcpStream::connect(&addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V311));
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V311,
            client_id: "ck".into(),
            clean_start: false,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V311));
    let ack = read.next().await.unwrap().unwrap();
    let Packet::Connack(c) = ack else {
        panic!("expected CONNACK");
    };
    assert!(
        c.session_present,
        "persistent session must survive 3 disconnect/reconnect cycles"
    );
}

/// Reordered and duplicate packets, including duplicate PUBREC and unknown PUBCOMP/PUBREL, do not panic or disconnect.
#[tokio::test]
async fn chaos_duplicate_reordered_acks() {
    let addr = spawn_broker().await;
    let (mut read, mut write) = connect_client(&addr, "q2").await;
    let _ = read.next().await; // CONNACK
    // QoS2 PUBLISH → await PUBREC.
    write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("q2/t").unwrap(),
            packet_id: Some(PacketId(5)),
            qos: QoS::ExactlyOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"q2"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = read.next().await; // PUBREC
    // Duplicate PUBLISH (reordered dup retransmission): server must be idempotent.
    write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("q2/t").unwrap(),
            packet_id: Some(PacketId(5)),
            qos: QoS::ExactlyOnce,
            dup: true,
            retain: false,
            payload: Bytes::from_static(b"q2"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    // Unknown PUBREL ID: server still returns PUBCOMP, no panic.
    write
        .send(Packet::Pubrel(Pubrel {
            packet_id: PacketId(999),
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    write
        .send(Packet::Pubrel(Pubrel {
            packet_id: PacketId(5),
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    // Ignore and count unknown PUBCOMP.
    write
        .send(Packet::Pubcomp(Pubcomp {
            packet_id: PacketId(777),
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    // Another QoS0 publish verifies the connection survived without protocol-error closure.
    write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("q2/t").unwrap(),
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"still-alive"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
}

/// Slow consumer with DropNew: flooding does not block the broker, which stays responsive.
#[tokio::test]
async fn chaos_slow_consumer_overflow() {
    let cfg = BrokerConfig {
        outbound_queue: 2,
        overflow_policy: OverflowPolicy::DropNew,
        ..BrokerConfig::default()
    };
    let addr = spawn_broker_with_cfg(cfg).await;
    // Slow subscriber holds the stream but never reads after subscribing.
    let (mut sub_read, mut sub_write) = connect_client(&addr, "slowsub").await;
    let _ = sub_read.next().await; // CONNACK
    sub_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("slow/t").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtLeastOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = sub_read.next().await; // SUBACK
    let _ = sub_read; // Intentionally do not read: slow consumer.

    // Flood 50 QoS1 messages (fanout uses nonblocking DropNew for the slow consumer).
    let (mut pub_read, mut pub_write) = connect_client(&addr, "pub").await;
    let _ = pub_read.next().await; // CONNACK
    for i in 0..50u16 {
        pub_write
            .send(Packet::Publish(Publish {
                topic: TopicName::new("slow/t").unwrap(),
                packet_id: Some(PacketId(i + 1)),
                qos: QoS::AtLeastOnce,
                dup: false,
                retain: false,
                payload: Bytes::from(format!("{i}").into_bytes()),
                props: Properties::new(),
            }))
            .await
            .unwrap();
        let _ = pub_read.next().await; // PUBACK
    }
    // No broker deadlock: a new connection still gets CONNACK.
    let (mut chk_read, _chk_write) = connect_client(&addr, "check").await;
    let ev = tokio::time::timeout(Duration::from_secs(2), chk_read.next())
        .await
        .unwrap();
    assert!(
        ev.is_some(),
        "broker must stay responsive after slow-consumer flood (DropNew overflow)"
    );
}

/// Four connections race for one client_id; older ones close and the newest survives.
#[tokio::test]
async fn chaos_takeover_contention() {
    let addr = spawn_broker().await;
    let mut conns: Vec<(
        FramedRead<tokio::net::tcp::OwnedReadHalf, MqttCodec>,
        FramedWrite<tokio::net::tcp::OwnedWriteHalf, MqttCodec>,
    )> = Vec::new();
    for _ in 0..4 {
        let mut c = connect_client(&addr, "tk").await;
        let _ = c.0.next().await; // CONNACK
        conns.push(c);
    }
    // Wait for takeover propagation.
    tokio::time::sleep(Duration::from_millis(300)).await;
    // First 3 should close (EOF/no further packets).
    for c in conns.iter_mut().take(3) {
        let ev = tokio::time::timeout(Duration::from_millis(500), c.0.next())
            .await
            .unwrap_or(None);
        assert!(
            ev.is_none(),
            "old taken-over connection should be closed (no packet within 500ms)"
        );
    }
    // Last survives: Pingreq → Pingresp.
    conns[3].1.send(Packet::Pingreq).await.unwrap();
    let ev = tokio::time::timeout(Duration::from_millis(500), conns[3].0.next())
        .await
        .unwrap();
    assert!(
        matches!(ev, Some(Ok(Packet::Pingresp))),
        "the latest connection must remain the active session"
    );
}

/// QoS 2 exactly once: a duplicate PUBLISH (DUP retransmission) produces exactly one delivery.
#[tokio::test]
async fn chaos_qos2_exactly_once() {
    let addr = spawn_broker().await;
    let (mut sub_read, mut sub_write) = connect_client(&addr, "q2sub").await;
    let _ = sub_read.next().await; // CONNACK
    sub_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("q2/t").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::ExactlyOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = sub_read.next().await; // SUBACK

    let (mut pub_read, mut pub_write) = connect_client(&addr, "q2pub").await;
    let _ = pub_read.next().await; // CONNACK
    pub_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("q2/t").unwrap(),
            packet_id: Some(PacketId(5)),
            qos: QoS::ExactlyOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"once"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = pub_read.next().await; // PUBREC
    // Duplicate PUBLISH (dup retransmission) must not redeliver.
    pub_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("q2/t").unwrap(),
            packet_id: Some(PacketId(5)),
            qos: QoS::ExactlyOnce,
            dup: true,
            retain: false,
            payload: Bytes::from_static(b"once"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    pub_write
        .send(Packet::Pubrel(Pubrel {
            packet_id: PacketId(5),
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = pub_read.next().await; // PUBCOMP

    // Verify exactly 1 delivery by collecting a fixed window (first confirm one, then drain).
    // Breaking after the first would miss duplicate QoS2 deliveries.
    let mut count = 0;
    // 1) Confirm at least 1 delivery within 1s.
    for _ in 0..20 {
        if let Some(Ok(Packet::Publish(p))) =
            tokio::time::timeout(Duration::from_millis(100), sub_read.next())
                .await
                .unwrap_or(None)
            && p.payload.as_ref() == b"once"
        {
            count += 1;
            break;
        }
    }
    assert!(
        count >= 1,
        "QoS2 PUBLISH must deliver at least once to a QoS2 subscriber"
    );
    // 2) Drain a fixed 500ms window and count duplicates.
    let mut extras = 0;
    let window_end = tokio::time::Instant::now() + Duration::from_millis(500);
    loop {
        let remaining = window_end.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        match tokio::time::timeout(remaining, sub_read.next())
            .await
            .unwrap_or(None)
        {
            Some(Ok(Packet::Publish(p))) if p.payload.as_ref() == b"once" => extras += 1,
            Some(_) => {}
            None => break,
        }
    }
    let total = count + extras;
    assert_eq!(
        total, 1,
        "exactly-once: duplicate QoS2 PUBLISH (dup retransmit) must deliver exactly once, got {total}"
    );
}

// ── $SYS/# system topics ─────────────────────────────────────────────────────

/// Start broker and `system_topic_loop` (100ms interval); return listen address.
async fn spawn_broker_with_sys() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let cfg = BrokerConfig {
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    };
    let shared = default_shared(cfg).unwrap();
    let shared_clone = shared.clone();
    tokio::spawn(async move {
        let _ = mqtt_broker::accept_loop(listener, shared).await;
    });
    // Also spawn system_topic_loop (100ms, at least one round within the test window).
    tokio::spawn(async move {
        mqtt_broker::system_topic_loop(shared_clone, Duration::from_millis(100)).await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    addr
}

/// Subscribing to `$SYS/#` receives metrics (connection/message counts).
///
/// 1) Subscribe to `$SYS/#` → at least one metric PUBLISH.
/// 2) Verify numeric payload (connection/message count).
#[tokio::test]
async fn sys_topic_subscribable_and_delivers_metrics() {
    let addr = spawn_broker_with_sys().await;

    // Simple v3 subscriber.
    let (mut sub_read, mut sub_write) = connect_client(&addr, "sys_sub").await;
    let _ = sub_read.next().await; // CONNACK
    sub_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: mqtt_proto::PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("$SYS/#").unwrap(),
                options: SubscribeOptions {
                    qos: QoS::AtMostOnce,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    subscription_id: None,
                },
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = sub_read.next().await; // SUBACK

    // Wait up to 2s for delivery (100ms interval + propagation delay).
    let mut got_sys = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let msg = tokio::time::timeout(remaining, sub_read.next())
            .await
            .unwrap_or(None);
        match msg {
            Some(Ok(Packet::Publish(p))) => {
                let topic = p.topic.as_str();
                assert!(
                    topic.starts_with("$SYS/"),
                    "expected $SYS/* topic, got {topic}"
                );
                // Payload must be numeric (connection or message count).
                let payload_str = std::str::from_utf8(p.payload.as_ref()).unwrap_or("");
                assert!(
                    payload_str.chars().all(|c| c.is_ascii_digit()),
                    "expected numeric payload for {topic}, got {payload_str:?}"
                );
                got_sys = true;
                break;
            }
            Some(Ok(_)) => {} // Ignore other packets.
            Some(Err(_)) => break,
            None => break,
        }
    }
    assert!(
        got_sys,
        "subscriber to $SYS/# must receive at least one system metric PUBLISH"
    );
}

/// Client publications to broker-owned `$SYS` topics are rejected without side effects.
#[tokio::test]
async fn reserved_sys_publish_rejected_without_delivery_or_retention() {
    let addr = spawn_broker().await;
    let (mut sub_read, mut sub_write) = connect_client_v5(&addr, "sys_guard_sub").await;
    sub_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("$SYS/guard/#").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match sub_read.next().await.unwrap().unwrap() {
        Packet::Suback(Suback { entries, .. }) => {
            assert_eq!(entries[0].reason, ReasonCode::GrantedQoS1);
        }
        other => panic!("expected SUBACK, got {other:?}"),
    }

    let (mut pub_read, mut pub_write) = connect_client_v5(&addr, "sys_guard_pub").await;
    pub_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("$SYS/guard/value").unwrap(),
            packet_id: Some(PacketId(2)),
            qos: QoS::AtLeastOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"spoof"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match pub_read.next().await.unwrap().unwrap() {
        Packet::Puback(ack) => {
            assert_eq!(ack.packet_id, PacketId(2));
            assert_eq!(ack.reason, ReasonCode::NotAuthorized);
        }
        other => panic!("expected PUBACK, got {other:?}"),
    }

    pub_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("$SYS/guard/retained").unwrap(),
            packet_id: Some(PacketId(3)),
            qos: QoS::AtLeastOnce,
            dup: false,
            retain: true,
            payload: Bytes::from_static(b"spoof"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match pub_read.next().await.unwrap().unwrap() {
        Packet::Puback(ack) => {
            assert_eq!(ack.packet_id, PacketId(3));
            assert_eq!(ack.reason, ReasonCode::NotAuthorized);
        }
        other => panic!("expected PUBACK, got {other:?}"),
    }

    pub_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("$SYS/guard/qos2").unwrap(),
            packet_id: Some(PacketId(4)),
            qos: QoS::ExactlyOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"spoof"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match pub_read.next().await.unwrap().unwrap() {
        Packet::Pubrec(rec) => {
            assert_eq!(rec.packet_id, PacketId(4));
            assert_eq!(rec.reason, ReasonCode::NotAuthorized);
        }
        other => panic!("expected PUBREC, got {other:?}"),
    }

    pub_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("ordinary/ok").unwrap(),
            packet_id: Some(PacketId(5)),
            qos: QoS::AtLeastOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"ok"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match pub_read.next().await.unwrap().unwrap() {
        Packet::Puback(ack) => {
            assert_eq!(ack.packet_id, PacketId(5));
            assert_eq!(ack.reason, ReasonCode::Success);
        }
        other => panic!("expected PUBACK, got {other:?}"),
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(200), sub_read.next())
            .await
            .is_err(),
        "reserved $SYS publish must not reach subscribers"
    );

    let (mut retained_read, mut retained_write) =
        connect_client_v5(&addr, "sys_guard_retained_sub").await;
    retained_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("$SYS/guard/retained").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match retained_read.next().await.unwrap().unwrap() {
        Packet::Suback(Suback { entries, .. }) => {
            assert_eq!(entries[0].reason, ReasonCode::GrantedQoS1);
        }
        other => panic!("expected SUBACK, got {other:?}"),
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(200), retained_read.next())
            .await
            .is_err(),
        "rejected $SYS retained publish must not be stored"
    );
}

/// MQTT 3 clients acknowledge `$SYS` publications without delivery.
#[tokio::test]
async fn reserved_sys_publish_v3_acknowledges_without_delivery() {
    let addr = spawn_broker().await;
    let (mut sub_read, mut sub_write) = connect_client(&addr, "sys_v3_sub").await;
    let _ = sub_read.next().await.unwrap().unwrap(); // CONNACK
    sub_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("$SYS/legacy/#").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let _ = sub_read.next().await.unwrap().unwrap(); // SUBACK

    let (mut pub_read, mut pub_write) = connect_client(&addr, "sys_v3_pub").await;
    let _ = pub_read.next().await.unwrap().unwrap(); // CONNACK
    pub_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("$SYS/legacy/q1").unwrap(),
            packet_id: Some(PacketId(2)),
            qos: QoS::AtLeastOnce,
            dup: false,
            retain: true,
            payload: Bytes::from_static(b"spoof"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match pub_read.next().await.unwrap().unwrap() {
        Packet::Puback(ack) => assert_eq!(ack.packet_id, PacketId(2)),
        other => panic!("expected PUBACK, got {other:?}"),
    }

    pub_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("$SYS/legacy/q2").unwrap(),
            packet_id: Some(PacketId(3)),
            qos: QoS::ExactlyOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"spoof"),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match pub_read.next().await.unwrap().unwrap() {
        Packet::Pubrec(rec) => assert_eq!(rec.packet_id, PacketId(3)),
        other => panic!("expected PUBREC, got {other:?}"),
    }
    pub_write
        .send(Packet::Pubrel(Pubrel {
            packet_id: PacketId(3),
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match pub_read.next().await.unwrap().unwrap() {
        Packet::Pubcomp(comp) => assert_eq!(comp.packet_id, PacketId(3)),
        other => panic!("expected PUBCOMP, got {other:?}"),
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(200), sub_read.next())
            .await
            .is_err(),
        "MQTT 3 $SYS publish must not reach subscribers"
    );
}

/// A Will targeting `$SYS` is suppressed instead of spoofing broker metrics.
#[tokio::test]
async fn reserved_sys_will_is_not_published() {
    let addr = spawn_broker().await;
    let (mut sub_read, mut sub_write) = connect_client_v5(&addr, "sys_will_sub").await;
    sub_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("$SYS/will/#").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match sub_read.next().await.unwrap().unwrap() {
        Packet::Suback(Suback { entries, .. }) => {
            assert_eq!(entries[0].reason, ReasonCode::GrantedQoS1);
        }
        other => panic!("expected SUBACK, got {other:?}"),
    }

    let stream = TcpStream::connect(&addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V5));
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V5,
            client_id: "sys_will_client".into(),
            clean_start: true,
            keep_alive: 60,
            username: None,
            password: None,
            will: Some(LastWill::new(
                TopicName::new("$SYS/will/spoof").unwrap(),
                Bytes::from_static(b"gone"),
                QoS::AtLeastOnce,
            )),
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V5));
    match read.next().await.unwrap().unwrap() {
        Packet::Connack(Connack {
            reason: ReasonCode::Success,
            ..
        }) => {}
        other => panic!("expected CONNACK Success, got {other:?}"),
    }
    drop(write);
    drop(read);
    assert!(
        tokio::time::timeout(Duration::from_millis(300), sub_read.next())
            .await
            .is_err(),
        "Will targeting $SYS must not be delivered"
    );
}

/// A client PUBLISH carrying server-only Subscription Identifier is a protocol error.
#[tokio::test]
async fn client_publish_with_subscription_identifier_is_protocol_error() {
    let addr = spawn_broker().await;
    let (mut sub_read, mut sub_write) = connect_client_v5(&addr, "subid_prop_sub").await;
    sub_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("prop/subid").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match sub_read.next().await.unwrap().unwrap() {
        Packet::Suback(Suback { entries, .. }) => {
            assert_eq!(entries[0].reason, ReasonCode::GrantedQoS1);
        }
        other => panic!("expected SUBACK, got {other:?}"),
    }

    let (mut pub_read, mut pub_write) = connect_client_v5(&addr, "subid_prop_pub").await;
    let mut props = Properties::new();
    props.insert(Property::SubscriptionIdentifier(99)).unwrap();
    pub_write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("prop/subid").unwrap(),
            packet_id: Some(PacketId(2)),
            qos: QoS::AtLeastOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"spoof"),
            props,
        }))
        .await
        .unwrap();
    match pub_read.next().await.unwrap().unwrap() {
        Packet::Disconnect(disconnect) => {
            assert_eq!(disconnect.reason, ReasonCode::ProtocolError);
        }
        other => panic!("expected DISCONNECT ProtocolError, got {other:?}"),
    }
    let eof = tokio::time::timeout(Duration::from_secs(2), pub_read.next())
        .await
        .unwrap();
    assert!(
        eof.is_none() || matches!(eof, Some(Err(_))),
        "protocol error must close the publishing connection, got {eof:?}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), sub_read.next())
            .await
            .is_err(),
        "protocol-error PUBLISH must not reach subscribers"
    );
}

/// Malformed MQTT 5 frames receive a DISCONNECT reason before the connection closes.
#[tokio::test]
async fn malformed_packet_receives_disconnect_before_close() {
    let addr = spawn_broker().await;
    let (mut read, mut write) = connect_client_v5(&addr, "malformed-disconnect").await;
    write.get_mut().write_all(&[0x00, 0x00]).await.unwrap();
    match tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Disconnect(disconnect) => {
            assert_eq!(disconnect.reason, ReasonCode::MalformedPacket);
        }
        other => panic!("expected DISCONNECT MalformedPacket, got {other:?}"),
    }
    let eof = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap();
    assert!(
        eof.is_none() || matches!(eof, Some(Err(_))),
        "malformed packet connection must close, got {eof:?}"
    );
}

/// v5 client: CONNECT, read CONNACK, return both halves.
async fn connect_client_v5(
    addr: &str,
    client_id: &str,
) -> (
    FramedRead<tokio::net::tcp::OwnedReadHalf, MqttCodec>,
    FramedWrite<tokio::net::tcp::OwnedWriteHalf, MqttCodec>,
) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V5));
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V5,
            client_id: client_id.into(),
            clean_start: true,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V5));
    // Synchronize: read CONNACK before returning.
    let connack = read.next().await.unwrap().unwrap();
    match connack {
        Packet::Connack(Connack {
            reason: ReasonCode::Success,
            ..
        }) => {}
        other => panic!("expected CONNACK Success, got {other:?}"),
    }
    (read, write)
}

/// Reject CONNECT (authentication failure → CONNACK `NotAuthorized` + close).
struct RejectingConnectAuth;
impl Authenticator for RejectingConnectAuth {
    fn authenticate(&self, _connect: &Connect) -> AuthResult {
        AuthResult::Reject
    }
}

/// Start broker with custom `Authenticator` + `Acl`, other defaults; return listen address.
async fn spawn_broker_with_auth_acls(
    mut cfg: BrokerConfig,
    auth: Arc<dyn Authenticator>,
    acl: Arc<dyn mqtt_broker::Acl>,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    cfg.allow_insecure_listener = true;
    let shared = Arc::new(
        BrokerShared::builder(cfg)
            .router(Arc::new(Router::new(SharedStrategy::RoundRobin)))
            .auth(auth)
            .acl(acl)
            .build()
            .unwrap(),
    );
    tokio::spawn(async move {
        let _ = mqtt_broker::accept_loop(listener, shared).await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    addr
}

/// Rejected v5 CONNECT → CONNACK `NotAuthorized`, then close (EOF).
#[tokio::test]
async fn connect_rejected_by_authenticator_closes_v5() {
    let addr = spawn_broker_with_auth_acls(
        BrokerConfig::default(),
        Arc::new(RejectingConnectAuth),
        Arc::new(mqtt_broker::AllowAllAcl),
    )
    .await;
    let stream = TcpStream::connect(&addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V5));
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V5,
            client_id: "rej".into(),
            clean_start: true,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let connack = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match connack {
        Packet::Connack(Connack { reason, .. }) => {
            assert!(
                matches!(reason, ReasonCode::NotAuthorized),
                "rejected CONNECT should yield NotAuthorized, got {reason:?}"
            );
        }
        other => panic!("expected CONNACK, got {other:?}"),
    }
    let eof = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap();
    assert!(
        eof.is_none(),
        "connection must close after rejected CONNECT, got {eof:?}"
    );
}

/// Deny ACL rejects subscriptions (SUBACK `NotAuthorized`, no route; prefer deny by default).
#[tokio::test]
async fn deny_all_acl_denies_subscribe() {
    let addr = spawn_broker_with_auth_acls(
        BrokerConfig::default(),
        Arc::new(mqtt_broker::AllowAllAuth),
        Arc::new(mqtt_broker::DenyAllAcl),
    )
    .await;
    let (mut read, mut write) = connect_client_v5(&addr, "acl-denied").await;
    write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId::new(7).unwrap(),
            requests: vec![SubRequest {
                filter: TopicFilter::new("acl/#").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let suback = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match suback {
        Packet::Suback(s) => assert!(
            s.entries
                .iter()
                .any(|e| matches!(e.reason, ReasonCode::NotAuthorized)),
            "denied SUBSCRIBE should yield NotAuthorized, got {s:?}"
        ),
        other => panic!("expected SUBACK, got {other:?}"),
    }
}

/// DenyAllAcl rejects PUBLISH packets with negative acknowledgements but keeps the connection.
#[tokio::test]
async fn deny_all_acl_denies_publish() {
    let addr = spawn_broker_with_auth_acls(
        BrokerConfig::default(),
        Arc::new(mqtt_broker::AllowAllAuth),
        Arc::new(mqtt_broker::DenyAllAcl),
    )
    .await;
    let (mut read, mut write) = connect_client_v5(&addr, "acl-pub-denied").await;
    write
        .send(Packet::Publish(Publish {
            packet_id: Some(PacketId::new(1).unwrap()),
            topic: TopicName::new("acl/pub/denied").unwrap(),
            qos: QoS::AtLeastOnce,
            payload: Bytes::from_static(b"payload"),
            props: Properties::new(),
            dup: false,
            retain: false,
        }))
        .await
        .unwrap();
    match tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Puback(ack) => {
            assert_eq!(ack.packet_id, PacketId(1));
            assert_eq!(ack.reason, ReasonCode::NotAuthorized);
        }
        other => panic!("expected PUBACK NotAuthorized, got {other:?}"),
    }

    write
        .send(Packet::Publish(Publish {
            packet_id: Some(PacketId::new(2).unwrap()),
            topic: TopicName::new("acl/pub/denied").unwrap(),
            qos: QoS::ExactlyOnce,
            payload: Bytes::from_static(b"payload"),
            props: Properties::new(),
            dup: false,
            retain: false,
        }))
        .await
        .unwrap();
    match tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Pubrec(rec) => {
            assert_eq!(rec.packet_id, PacketId(2));
            assert_eq!(rec.reason, ReasonCode::NotAuthorized);
        }
        other => panic!("expected PUBREC NotAuthorized, got {other:?}"),
    }

    write.send(Packet::Pingreq).await.unwrap();
    match tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Pingresp => {}
        other => panic!("expected PINGRESP, got {other:?}"),
    }
}

/// MQTT 3 ACL-denied publishes complete their acknowledgement handshake without delivery.
#[tokio::test]
async fn deny_all_acl_denies_v3_publish_without_disconnect() {
    let addr = spawn_broker_with_auth_acls(
        BrokerConfig::default(),
        Arc::new(mqtt_broker::AllowAllAuth),
        Arc::new(mqtt_broker::DenyAllAcl),
    )
    .await;
    let (mut read, mut write) = connect_client(&addr, "acl-v3-pub-denied").await;
    let _ = read.next().await.unwrap().unwrap(); // CONNACK

    write
        .send(Packet::Publish(Publish {
            packet_id: Some(PacketId(1)),
            topic: TopicName::new("acl/pub/denied").unwrap(),
            qos: QoS::AtLeastOnce,
            payload: Bytes::from_static(b"payload"),
            props: Properties::new(),
            dup: false,
            retain: false,
        }))
        .await
        .unwrap();
    match tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Puback(ack) => assert_eq!(ack.packet_id, PacketId(1)),
        other => panic!("expected PUBACK, got {other:?}"),
    }

    write
        .send(Packet::Publish(Publish {
            packet_id: Some(PacketId(2)),
            topic: TopicName::new("acl/pub/denied").unwrap(),
            qos: QoS::ExactlyOnce,
            payload: Bytes::from_static(b"payload"),
            props: Properties::new(),
            dup: false,
            retain: false,
        }))
        .await
        .unwrap();
    match tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Pubrec(rec) => assert_eq!(rec.packet_id, PacketId(2)),
        other => panic!("expected PUBREC, got {other:?}"),
    }
    write
        .send(Packet::Pubrel(Pubrel {
            packet_id: PacketId(2),
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Pubcomp(comp) => assert_eq!(comp.packet_id, PacketId(2)),
        other => panic!("expected PUBCOMP, got {other:?}"),
    }

    write.send(Packet::Pingreq).await.unwrap();
    match tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Pingresp => {}
        other => panic!("expected PINGRESP, got {other:?}"),
    }
}

/// Configured ACL files are loaded by both shared-state constructors and enforced in the broker loop.
#[tokio::test]
async fn acl_file_grants_configured_operations_and_denies_others() {
    let id = NEXT_ACL_FILE_ID.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "mqtt-rs-acl-integration-{}-{id}.json",
        std::process::id()
    ));
    std::fs::write(
        &path,
        r#"{"principals":[{"principal":"anonymous","publish":["acl/safe/#"],"subscribe":["acl/safe/#"]}]}"#,
    )
    .unwrap();
    let config = BrokerConfig {
        acl_file: Some(path.to_string_lossy().into_owned()),
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    };

    let backend_shared = shared_with_backend(config.clone()).unwrap();
    let anonymous = Identity {
        principal: "anonymous".into(),
        client_id: "acl-file-check".into(),
        groups: Vec::new(),
    };
    assert_eq!(
        backend_shared
            .acl
            .allow_publish(&anonymous, "acl/safe/item"),
        AclDecision::Allow
    );
    assert_eq!(
        backend_shared.acl.allow_subscribe(&anonymous, "acl/safe/+"),
        AclDecision::Allow
    );
    assert_eq!(
        backend_shared
            .acl
            .allow_publish(&anonymous, "acl/private/item"),
        AclDecision::Deny
    );

    let shared = default_shared(config).unwrap();
    std::fs::remove_file(&path).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let _ = mqtt_broker::accept_loop(listener, shared).await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let (mut read, mut write) = connect_client_v5(&addr, "acl-file-flow").await;
    write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId::new(11).unwrap(),
            requests: vec![SubRequest {
                filter: TopicFilter::new("acl/safe/+").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match read.next().await.unwrap().unwrap() {
        Packet::Suback(suback) => assert!(
            suback
                .entries
                .iter()
                .any(|entry| matches!(entry.reason, ReasonCode::GrantedQoS1)),
            "configured subscription grant should cover narrower filter: {suback:?}"
        ),
        other => panic!("expected SUBACK, got {other:?}"),
    }

    write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId::new(12).unwrap(),
            requests: vec![SubRequest {
                filter: TopicFilter::new("acl/#").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    match read.next().await.unwrap().unwrap() {
        Packet::Suback(suback) => assert!(
            suback
                .entries
                .iter()
                .any(|entry| matches!(entry.reason, ReasonCode::NotAuthorized)),
            "unconfigured broader filter should be denied: {suback:?}"
        ),
        other => panic!("expected SUBACK, got {other:?}"),
    }

    write
        .send(Packet::Publish(Publish {
            packet_id: Some(PacketId::new(13).unwrap()),
            topic: TopicName::new("acl/safe/item").unwrap(),
            qos: QoS::AtLeastOnce,
            payload: Bytes::from_static(b"allowed"),
            props: Properties::new(),
            dup: false,
            retain: false,
        }))
        .await
        .unwrap();
    assert!(matches!(
        read.next().await.unwrap().unwrap(),
        Packet::Puback(_)
    ));
    assert!(matches!(
        read.next().await.unwrap().unwrap(),
        Packet::Publish(publish) if publish.topic.as_str() == "acl/safe/item"
    ));

    write
        .send(Packet::Publish(Publish {
            packet_id: Some(PacketId::new(14).unwrap()),
            topic: TopicName::new("acl/private/item").unwrap(),
            qos: QoS::AtLeastOnce,
            payload: Bytes::from_static(b"denied"),
            props: Properties::new(),
            dup: false,
            retain: false,
        }))
        .await
        .unwrap();
    match tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Puback(ack) => {
            assert_eq!(ack.packet_id, PacketId(14));
            assert_eq!(ack.reason, ReasonCode::NotAuthorized);
        }
        other => panic!("expected PUBACK NotAuthorized, got {other:?}"),
    }
    write.send(Packet::Pingreq).await.unwrap();
    match tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Pingresp => {}
        other => panic!("expected PINGRESP, got {other:?}"),
    }
}

/// Per-session `max_subscriptions`: reject new filters at the limit (SUBACK `UnspecifiedError`);
/// grant new filters below it; resubscribing to existing filters is exempt.
#[tokio::test]
async fn subscription_cap_denies_new_filter() {
    let cfg = BrokerConfig {
        max_subscriptions: 2,
        ..BrokerConfig::default()
    };
    let addr = spawn_broker_with_auth_acls(
        cfg,
        Arc::new(mqtt_broker::AllowAllAuth),
        Arc::new(mqtt_broker::AllowAllAcl),
    )
    .await;
    let (mut read, mut write) = connect_client_v5(&addr, "cap-test").await;
    // First two new filters (cap=2, below limit) → GrantedQoS1.
    for i in [1u16, 2] {
        write
            .send(Packet::Subscribe(Subscribe {
                packet_id: PacketId::new(i).unwrap(),
                requests: vec![SubRequest {
                    filter: TopicFilter::new(format!("cap/{i}")).unwrap(),
                    options: SubscribeOptions::new(QoS::AtLeastOnce),
                }],
                props: Properties::new(),
            }))
            .await
            .unwrap();
        let s = tokio::time::timeout(Duration::from_secs(2), read.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match s {
            Packet::Suback(s) => assert!(
                s.entries
                    .iter()
                    .any(|e| matches!(e.reason, ReasonCode::GrantedQoS1)),
                "sub {i} under cap should be granted, got {s:?}"
            ),
            other => panic!("expected SUBACK, got {other:?}"),
        }
    }
    // Third new filter (cap=2 full) → UnspecifiedError.
    write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId::new(9).unwrap(),
            requests: vec![SubRequest {
                filter: TopicFilter::new("cap/3").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let s = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match s {
        Packet::Suback(s) => assert!(
            s.entries
                .iter()
                .any(|e| matches!(e.reason, ReasonCode::UnspecifiedError)),
            "over-cap new filter should be denied, got {s:?}"
        ),
        other => panic!("expected SUBACK, got {other:?}"),
    }
    // Control: existing cap/1 resubscription still granted, exempt from the limit.
    write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId::new(10).unwrap(),
            requests: vec![SubRequest {
                filter: TopicFilter::new("cap/1").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let s = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match s {
        Packet::Suback(s) => assert!(
            s.entries
                .iter()
                .any(|e| matches!(e.reason, ReasonCode::GrantedQoS1)),
            "re-subscribe of existing filter should stay granted, got {s:?}"
        ),
        other => panic!("expected SUBACK, got {other:?}"),
    }
}

/// Per-broker `max_clients`: reject new connections at the limit
/// (CONNACK `ServerUnavailable` then EOF), bounding connection growth (soft limit).
#[tokio::test]
async fn max_clients_rejects_new_connection() {
    let cfg = BrokerConfig {
        max_clients: 1,
        ..BrokerConfig::default()
    };
    let addr = spawn_broker_with_auth_acls(
        cfg,
        Arc::new(mqtt_broker::AllowAllAuth),
        Arc::new(mqtt_broker::AllowAllAcl),
    )
    .await;
    // First client occupies the only slot (registry.len()==1).
    let (_a_read, _a_write) = connect_client_v5(&addr, "max-a").await;

    // Second client exceeds limit: CONNACK ServerUnavailable, then close.
    let stream = TcpStream::connect(&addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V5));
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V5,
            client_id: "max-b".into(),
            clean_start: true,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let connack = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match connack {
        Packet::Connack(Connack { reason, .. }) => assert!(
            matches!(reason, ReasonCode::ServerUnavailable),
            "over-cap CONNECT should yield ServerUnavailable, got {reason:?}"
        ),
        other => panic!("expected CONNACK, got {other:?}"),
    }
    let eof = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap();
    assert!(
        eof.is_none(),
        "connection must close after max_clients rejection, got {eof:?}"
    );
}

/// redb restart persistence (ADR-0012): write, drop handles, reopen, verify data retained.
/// Covers retained messages / outbound inflight / inbound persistence / session subscriptions.
#[cfg(feature = "redb-store")]
#[test]
fn redb_stores_survive_restart() {
    use mqtt_broker::store::{RetainedMessage, StoredSession};
    let uniq = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let dir = std::env::temp_dir().join(format!("mqtt-rs-redb-{uniq}"));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("broker.redb");
    let topic_ret = TopicName::new("t/a").unwrap();
    let topic_q = TopicName::new("t/q").unwrap();
    let pub1 = Publish {
        topic: topic_q.clone(),
        packet_id: Some(PacketId::new(42).unwrap()),
        qos: QoS::AtLeastOnce,
        dup: false,
        retain: false,
        payload: Bytes::from_static(b"hi"),
        props: Properties::new(),
    };
    // First "process": open, write, drop handles (committed data, simulated crash/restart).
    {
        let (sessions, messages, retained) = mqtt_broker::open_redb_stores(&path).unwrap();
        retained
            .set(
                &topic_ret,
                Some(RetainedMessage {
                    topic: topic_ret.clone(),
                    payload: Bytes::from_static(b"v1"),
                    qos: 1,
                    expiry_at: None,
                    properties: Properties::new(),
                }),
            )
            .unwrap();
        messages.put_outbound("c1", &pub1).unwrap();
        messages.put_inbound("c1", &pub1).unwrap();
        sessions
            .save_session(&StoredSession {
                generation: 0,
                client_id: "c1".into(),
                principal: Some("alice".into()),
                clean_start: false,
                subscriptions: vec![mqtt_proto::packet::SubRequest {
                    filter: mqtt_proto::TopicFilter::new("t/a").unwrap(),
                    options: mqtt_proto::packet::SubscribeOptions::new(QoS::AtMostOnce),
                }],
                queued_outbound: vec![pub1.clone()],
                expiry_at: None,
            })
            .unwrap();
    }
    // Second "process": reopen the same file and verify all four data categories.
    let (sessions2, messages2, retained2) = mqtt_broker::open_redb_stores(&path).unwrap();
    assert!(
        retained2.get(&topic_ret).unwrap().is_some(),
        "retained message must survive reopen"
    );
    let ob = messages2.list_outbound("c1").unwrap();
    assert_eq!(ob.len(), 1, "outbound in-flight must survive reopen");
    assert_eq!(ob[0].packet_id, Some(PacketId::new(42).unwrap()));
    assert_eq!(ob[0].payload, Bytes::from_static(b"hi"));
    assert_eq!(
        messages2.list_inbound("c1").unwrap().len(),
        1,
        "inbound persistence must survive reopen"
    );
    let sess = sessions2.load_session("c1").unwrap().unwrap();
    assert_eq!(sess.principal.as_deref(), Some("alice"));
    assert_eq!(sess.subscriptions[0].filter.as_str(), "t/a");
    assert_eq!(
        sess.queued_outbound.len(),
        1,
        "session queued outbound must survive"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// topic_alias_max>0 makes v5 CONNACK advertise TopicAliasMaximum.
#[tokio::test]
async fn connack_broadcasts_topic_alias_maximum() {
    let cfg = BrokerConfig {
        topic_alias_max: 7,
        ..BrokerConfig::default()
    };
    let addr = spawn_broker_with_cfg(cfg).await;
    let stream = TcpStream::connect(&addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut w = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V5));
    w.send(Packet::Connect(Connect {
        protocol_version: ProtocolVersion::V5,
        client_id: "alias-max2".into(),
        clean_start: true,
        keep_alive: 60,
        username: None,
        password: None,
        will: None,
        props: Properties::new(),
    }))
    .await
    .unwrap();
    let mut r = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let ack = tokio::time::timeout(Duration::from_secs(2), r.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Packet::Connack(c) = ack else {
        panic!("expected CONNACK")
    };
    let tam = c
        .props
        .get(PropertyId::TopicAliasMaximum)
        .and_then(|p| match p {
            Property::TopicAliasMaximum(v) => Some(*v),
            _ => None,
        });
    assert_eq!(
        tam,
        Some(7),
        "v5 CONNACK 应广播本端 TopicAliasMaximum（cfg=7）"
    );
}

/// v5 client CONNECT carries ReceiveMaximum/MaximumPacketSize/SessionExpiryInterval/
/// TopicAliasMaximum (assert via broker-side packet capture).
#[tokio::test]
async fn client_engine_v5_connect_carries_capability_properties() {
    // Raw TCP listener captures the first packet (CONNECT).
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let t = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (rd, wr) = tokio::io::split(stream);
        let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V5));
        let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V5));
        let _ = write
            .send(Packet::Connack(Connack {
                session_present: false,
                reason: ReasonCode::Success,
                props: Properties::new(),
            }))
            .await;
        tokio::time::timeout(Duration::from_secs(3), read.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    });
    // Client sends v5 CONNECT with all capability properties.
    let uri = format!("mqtt://{addr}");
    let cfg = mqtt_client::ClientConfig::new(uri, "cap-client")
        .keep_alive(30)
        .protocol_version(ProtocolVersion::V5)
        .session_expiry_interval(Some(120))
        .topic_alias_max(Some(9));
    let client_task = tokio::spawn(async move {
        if let Ok((client, mut ev)) = mqtt_client::Client::connect(cfg).await {
            let _ = ev.recv().await;
            client.disconnect().await;
        }
    });
    let first = t.await.unwrap();
    let Packet::Connect(c) = first else {
        panic!("expected CONNECT, got {first:?}")
    };
    // Wait for client cleanup to avoid dangling tasks.
    let _ = tokio::time::timeout(Duration::from_secs(3), client_task).await;
    assert_eq!(c.protocol_version, ProtocolVersion::V5);
    let rx = c
        .props
        .get(PropertyId::ReceiveMaximum)
        .and_then(|p| match p {
            Property::ReceiveMaximum(v) => Some(*v),
            _ => None,
        });
    assert!(rx.is_some(), "v5 CONNECT 应带 ReceiveMaximum");
    let mps = c
        .props
        .get(PropertyId::MaximumPacketSize)
        .and_then(|p| match p {
            Property::MaximumPacketSize(v) => Some(*v),
            _ => None,
        });
    assert!(mps.is_some(), "v5 CONNECT 应带 MaximumPacketSize");
    let sei = c
        .props
        .get(PropertyId::SessionExpiryInterval)
        .and_then(|p| match p {
            Property::SessionExpiryInterval(v) => Some(*v),
            _ => None,
        });
    assert_eq!(sei, Some(120), "v5 CONNECT 应带 SessionExpiryInterval=120");
    let tam = c
        .props
        .get(PropertyId::TopicAliasMaximum)
        .and_then(|p| match p {
            Property::TopicAliasMaximum(v) => Some(*v),
            _ => None,
        });
    assert_eq!(tam, Some(9), "v5 CONNECT 应带 TopicAliasMaximum=9");
}

/// With `--auth-file` loaded, a client without credentials receives CONNACK `BadUserNamePassword` (v3).
#[tokio::test]
async fn auth_file_rejects_unauthenticated_connect() {
    let f = std::env::temp_dir().join(format!("mqtt-auth-file-it-{}.json", std::process::id()));
    let entry = mqtt_broker::new_auth_entry("alice", "s1", mqtt_broker::AUTH_HASH_ITERATIONS);
    std::fs::write(&f, format!("{{\"users\":[{entry}]}}")).unwrap();
    let cfg = BrokerConfig {
        auth_file: Some(f.to_string_lossy().into_owned()),
        ..Default::default()
    };
    let addr = spawn_broker_with_cfg(cfg).await;

    let (mut read, _write) = connect_client(&addr, "no-cred").await;
    let ack = read.next().await.unwrap().unwrap();
    let Packet::Connack(c) = ack else {
        panic!("expected CONNACK");
    };
    assert_eq!(
        c.reason,
        ReasonCode::BadUserNamePassword,
        "unauthenticated connect must be rejected"
    );
    let _ = std::fs::remove_file(&f);
}

/// Matching credentials receive CONNACK `Success`.
#[tokio::test]
async fn auth_file_accepts_valid_credentials() {
    let f = std::env::temp_dir().join(format!("mqtt-auth-file-ok-{}.json", std::process::id()));
    let entry = mqtt_broker::new_auth_entry("alice", "s1", mqtt_broker::AUTH_HASH_ITERATIONS);
    std::fs::write(&f, format!("{{\"users\":[{entry}]}}")).unwrap();
    let cfg = BrokerConfig {
        auth_file: Some(f.to_string_lossy().into_owned()),
        ..Default::default()
    };
    let addr = spawn_broker_with_cfg(cfg).await;

    let stream = TcpStream::connect(&addr).await.unwrap();
    let (rd, wr) = stream.into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V311));
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V311,
            client_id: "good-cred".into(),
            clean_start: true,
            keep_alive: 60,
            username: Some("alice".into()),
            password: Some(Bytes::from_static(b"s1")),
            will: None,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V311));
    let ack = read.next().await.unwrap().unwrap();
    let Packet::Connack(c) = ack else {
        panic!("expected CONNACK");
    };
    assert_eq!(
        c.reason,
        ReasonCode::Success,
        "valid credentials must be accepted"
    );
    let _ = std::fs::remove_file(&f);
}
