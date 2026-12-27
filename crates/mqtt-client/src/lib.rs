//! MQTT client engine: publish/subscribe, automatic reconnect, offline buffering, and events.
//!
//! A connection task reconnects with exponential backoff and jitter; disconnected QoS1/2 publishes enter a bounded
//! offline queue and replay in order. Applications issue `Client::publish/subscribe` commands and consume `events`.
//!
//! Entry [`Client`] (driver on the caller's Tokio runtime): [`Client::connect`] returns
//! `(Client, EventReceiver)`; [`ClientConfig`] holds URI, version (v3.1.1/v5),
//! keep_alive, reconnect (backoff+jitter+limit), offline buffering (bounds+overflow policy), Will, TLS,
//! and v5 capabilities (`receive_maximum`/`max_packet_size`/`session_expiry_interval`/`topic_alias_max`).
//! [`ClientEvent`] yields `Message` / `Connected` / `Disconnected` / `Published`;
//! replay inflight with DUP=1 after reconnect.
//!
//! The core forbids unsafe.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod auth;
pub mod config;
pub mod engine;
pub mod error;
pub mod event;
mod event_queue;
mod persistence;

pub use auth::{AuthSession, EnhancedAuth};
pub use config::ClientConfig;
pub use engine::Client;
pub use error::{ClientCodecError, ClientConnectError, ClientError};
pub use event::{ClientEvent, PublishResult};
pub use event_queue::EventReceiver;
pub use mqtt_proto::Message;
