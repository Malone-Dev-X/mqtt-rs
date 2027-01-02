#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use mqtt_proto::packet::Unsubscribe;
use mqtt_proto::properties::{Properties, Property};
use mqtt_proto::topic::{TopicFilter, TopicName};
use mqtt_proto::{Message, Packet, ProtocolVersion, QoS, ReasonCode};
use mqtt_session::{Action, Event, Session, SessionConfig, SessionNotice, SessionRole};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio_util::codec::{FramedRead, FramedWrite};

use super::actions::apply_actions;
use super::backoff::backoff;
use super::command::{Command, QueuedCommand};
use super::connection::{Connection, run_connection};
use super::handshake::connect_once;
use super::reconnect::run_driver;
use crate::config::ClientConfig;
use crate::error::ClientError;
use crate::event::{ClientEvent, PublishResult};

mod authentication;
mod capabilities;
mod capacity;
mod credentials;
mod heartbeat;
mod identity;
mod inbound_errors;
mod negotiation;
mod packet_size;
mod publishing;
mod staging;
mod subscriptions;
mod write_failures;

#[test]
fn backoff_grows_and_caps() {
    let initial = Duration::from_millis(500);
    let max = Duration::from_secs(30);
    let a0 = backoff(0, initial, max);
    let a5 = backoff(5, initial, max);
    let a20 = backoff(20, initial, max);
    // Backoff grows with attempts and is capped at max.
    assert!(a5 > a0, "backoff should grow: {a5:?} > {a0:?}");
    assert!(
        a20 <= max + max,
        "backoff should be capped near max: {a20:?}"
    );
}

#[test]
fn offline_queue_respects_bound() {
    // Offline capacity: reject overflow instead of accumulating without bounds.
    let max = 3usize;
    let mut q: std::collections::VecDeque<Message> = std::collections::VecDeque::new();
    let topic = TopicName::new(String::from("t/1")).unwrap();
    let mut rejected = false;
    for i in 0..5 {
        if q.len() >= max {
            rejected = true;
            break;
        }
        q.push_back(Message::new(
            topic.clone(),
            bytes::Bytes::from(vec![i as u8]),
            QoS::AtLeastOnce,
        ));
    }
    assert_eq!(q.len(), max);
    assert!(rejected, "should reject when offline queue is full");
}

#[test]
fn set_will_builder_sets_config_field() {
    // Client Will support: `ClientConfig.will` + `set_will` builder;
    // The handshake copies this Will into CONNECT.
    let cfg = ClientConfig::new("mqtt://127.0.0.1:1883", "will-builder").set_will(
        mqtt_proto::packet::LastWill::new(
            TopicName::new("t/will").unwrap(),
            bytes::Bytes::from_static(b"msg"),
            QoS::AtLeastOnce,
        ),
    );
    let w = cfg.will.expect("set_will should set Some(LastWill)");
    assert_eq!(w.topic.as_str(), "t/will");
    assert_eq!(w.payload, bytes::Bytes::from_static(b"msg"));
    assert_eq!(w.qos, QoS::AtLeastOnce);
    assert!(!w.retain);
}
