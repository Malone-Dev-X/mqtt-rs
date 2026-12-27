//! mqtt-client: asynchronous MQTT client engine with reconnect, offline buffering, and events.
//!
//! [`Client::connect`] starts a background driver on the caller's Tokio runtime and returns a
//! cloneable [`Client`] handle plus an [`EventReceiver`]. The driver reconnects with exponential
//! backoff and jitter, queues disconnected QoS 1/2 publications within bounded offline limits, and
//! replays them in order after reconnect.
//!
//! # Entry points
//!
//! - Build a [`ClientConfig`] for the broker URI, protocol version, keep-alive, credentials, Will,
//!   TLS, and MQTT 5 limits (receive maximum, maximum packet size, session expiry, topic aliases).
//! - Call [`Client::publish`], [`Client::publish_properties`], [`Client::subscribe`],
//!   [`Client::subscribe_with_options`], [`Client::unsubscribe`], [`Client::reauthenticate`], or
//!   [`Client::disconnect`].
//! - Consume [`ClientEvent`] values (`Message`, `Connected`, `Disconnected`, `Published`,
//!   `PublishRejected`, `ConnectFailed`) from [`EventReceiver`]. [`PublishResult`] reports whether
//!   a publication was sent or queued offline, and [`ConnectFailure`] carries terminal connect
//!   details.
//! - Enhanced authentication uses [`EnhancedAuth`] and [`AuthSession`].
//!
//! All supported items are available from the crate root; no submodules are public. The crate
//! requires the Rust standard library and a Tokio runtime; it defines no Cargo feature flags.
//!
//! # Errors and compatibility
//!
//! Operations return [`ClientError`], with typed [`ClientConnectError`] and [`ClientCodecError`]
//! sources where applicable. Public enums are `#[non_exhaustive]`; downstream matches on client
//! events, results, and errors must include a wildcard arm.
//!
//! # Examples
//!
//! Build configuration without network I/O:
//!
//! ```
//! use mqtt_client::ClientConfig;
//! use mqtt_proto::ProtocolVersion;
//!
//! let config = ClientConfig::new("mqtt://127.0.0.1:1883", "demo")
//!     .protocol_version(ProtocolVersion::V5)
//!     .keep_alive(30);
//! assert_eq!(config.client_id, "demo");
//! assert_eq!(config.protocol_version, ProtocolVersion::V5);
//! ```
//!
//! Connect, subscribe, and publish on a running broker:
//!
//! ```no_run
//! use mqtt_client::{Client, ClientConfig, ClientEvent};
//! use mqtt_proto::QoS;
//!
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! let config = ClientConfig::new("mqtt://127.0.0.1:1883", "demo");
//! let (client, mut events) = Client::connect(config).await?;
//! client.subscribe("sensors/#", QoS::AtLeastOnce).await?;
//! client
//!     .publish("sensors/room1", b"21.5".to_vec(), QoS::AtLeastOnce, false)
//!     .await?;
//! while let Some(event) = events.recv().await {
//!     if let ClientEvent::Message(message) = event {
//!         println!("{}", message.topic);
//!         break;
//!     }
//! }
//! client.disconnect().await;
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod auth;
mod config;
mod engine;
mod error;
mod event;
mod event_queue;
mod persistence;

pub use auth::{AuthSession, EnhancedAuth};
pub use config::ClientConfig;
pub use engine::Client;
pub use error::{ClientCodecError, ClientConnectError, ClientError};
pub use event::{ClientEvent, ConnectFailure, PublishResult};
pub use event_queue::EventReceiver;
pub use mqtt_proto::Message;
