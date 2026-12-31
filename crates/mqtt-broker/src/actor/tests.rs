#![allow(clippy::unwrap_used)]
use super::lifecycle::{expiry_anchor, resolve_session, session_expiry_interval};
use super::persistence::persist;
use super::will::will_delay_interval;
use super::*;
use crate::broker_shared::{BrokerShared, default_shared};
use crate::config::BrokerConfig;
use crate::deliver::RoutedPublish;
use crate::store::{RetainedMessage, StoredSession};
use bytes::Bytes;
use mqtt_proto::packet::{Connect, Publish, SubscribeOptions};
use mqtt_proto::properties::{Properties, Property};
use mqtt_proto::reason::ReasonCode;
use mqtt_proto::{Packet, ProtocolVersion, QoS};
use mqtt_session::{Action, Event, Session, SessionConfig, SessionRole};
use std::sync::Arc;
use std::time::{Duration, Instant};

mod actions;
mod actions_batch;
mod capacity;
mod delivery_drop_old;
mod durable_queue;
mod heartbeat;
mod lifecycle_races;
mod listeners;
mod message_expiry;
mod metrics;
#[cfg(feature = "redb-store")]
mod offline_batch;
mod online_recovery;
mod packet_size;
mod persistence;
mod persistence_cleanup;
#[cfg(feature = "redb-store")]
mod publish_batch;
mod rate_limit;
mod retained_quota;
mod security;
mod store_failures;
#[cfg(feature = "redb-store")]
mod subscribe_batch;
mod unsubscribe;
mod will_lifecycle;

/// Redb transaction scheduling under loaded Windows CI runners can exceed two seconds.
#[cfg(feature = "redb-store")]
const REDB_TEST_TIMEOUT: Duration = Duration::from_secs(10);

#[test]
fn session_expiry_v3_is_infinite() {
    assert_eq!(
        session_expiry_interval(&Properties::new(), ProtocolVersion::V311),
        u32::MAX
    );
}

#[test]
fn session_expiry_v5_default_zero() {
    assert_eq!(
        session_expiry_interval(&Properties::new(), ProtocolVersion::V5),
        0
    );
}

#[test]
fn session_expiry_v5_reads_prop() {
    let mut p = Properties::new();
    p.insert(Property::SessionExpiryInterval(3600)).unwrap();
    assert_eq!(session_expiry_interval(&p, ProtocolVersion::V5), 3600);
}

#[test]
fn expiry_anchor_max_is_none() {
    assert!(expiry_anchor(u32::MAX, Instant::now()).is_none());
}

#[test]
fn expiry_anchor_finite_is_future() {
    let now = Instant::now();
    let a = expiry_anchor(100, now).unwrap();
    assert!(a >= now);
}

#[test]
fn will_delay_v3_always_zero() {
    let mut p = Properties::new();
    p.insert(Property::WillDelayInterval(500)).unwrap();
    // Always 0 outside v5.
    assert_eq!(will_delay_interval(&p, ProtocolVersion::V311), 0);
    // v5 reads the property.
    assert_eq!(will_delay_interval(&p, ProtocolVersion::V5), 500);
    // v5 defaults to 0.
    assert_eq!(
        will_delay_interval(&Properties::new(), ProtocolVersion::V5),
        0
    );
}

/// Background expiry sweep removes expired sessions, retaining `expiry_at=None` (v3 unlimited;; ADR-0011).
#[tokio::test]
async fn expiry_sweep_drops_expired_keeps_infinite() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    let now = Instant::now();
    shared
        .sessions
        .save_session(&StoredSession {
            generation: 0,
            client_id: "expired".into(),
            principal: None,
            clean_start: false,
            subscriptions: Vec::new(),
            queued_outbound: Vec::new(),
            expiry_at: Some(now + std::time::Duration::from_millis(30)),
        })
        .unwrap();
    shared
        .sessions
        .save_session(&StoredSession {
            generation: 0,
            client_id: "infinite".into(),
            principal: None,
            clean_start: false,
            subscriptions: Vec::new(),
            queued_outbound: Vec::new(),
            expiry_at: None,
        })
        .unwrap();

    let sweep = tokio::spawn(expiry_sweep_loop(
        shared.clone(),
        std::time::Duration::from_millis(10),
    ));
    // Wait 3 sweep ticks + expiry window.
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert!(
        shared.sessions.load_session("expired").unwrap().is_none(),
        "expired session must be swept"
    );
    assert!(
        shared.sessions.load_session("infinite").unwrap().is_some(),
        "infinite (v3) session must not be swept"
    );
    sweep.abort();
}

/// Background Message Expiry purge removes offline/retained messages by `expiry`/`expiry_at` (ADR-0011).
#[tokio::test]
async fn message_expiry_background_purge() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    let past = Instant::now() - Duration::from_millis(50);
    let publish = Publish {
        topic: mqtt_proto::topic::TopicName::new("me/t").unwrap(),
        packet_id: None,
        qos: QoS::AtLeastOnce,
        dup: false,
        retain: false,
        payload: Bytes::from_static(b"hello"),
        props: Properties::new(),
    };
    let rp = RoutedPublish::from_publish(
        &publish,
        "c1",
        SubscribeOptions::new(QoS::AtLeastOnce),
        Vec::new(),
    );
    shared
        .messages
        .enqueue_offline(
            "c1",
            &rp.msg,
            Some(past),
            crate::store::OfflineLimits {
                max_entries: 10,
                max_bytes: 1024,
                drop_old: false,
            },
        )
        .unwrap();
    shared
        .retained
        .set(
            &mqtt_proto::topic::TopicName::new("rt").unwrap(),
            Some(RetainedMessage {
                topic: mqtt_proto::topic::TopicName::new("rt").unwrap(),
                payload: Bytes::from_static(b"r"),
                qos: 1,
                expiry_at: Some(past),
                properties: Properties::new(),
            }),
        )
        .unwrap();
    let counts = sweep_once(&shared, Instant::now()).await.unwrap();
    assert_eq!(counts.offline_msgs, 1, "expired offline msg must be purged");
    assert_eq!(
        counts.retained_msgs, 1,
        "expired retained msg must be purged"
    );
    assert!(
        shared.messages.next_offline("c1").unwrap().is_none(),
        "emptied offline queue removed"
    );
    assert!(
        shared
            .retained
            .get(&mqtt_proto::topic::TopicName::new("rt").unwrap())
            .unwrap()
            .is_none()
    );
}
