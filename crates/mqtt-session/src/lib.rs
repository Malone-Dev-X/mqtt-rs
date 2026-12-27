//! mqtt-session: pure MQTT single-connection protocol state machine.
//!
//! Events go in and ordered actions come out: [`Session::handle`] accepts [`Event`] values at an
//! injected [`Instant`] and returns `Vec<Action>` for the upper layer (broker or client) to
//! execute. There is no I/O, networking, Tokio, or ambient clock; time only advances through
//! injected [`Duration`] and [`Instant`] values.
//!
//! # Entry points
//!
//! - Configure a client or server state machine with [`SessionConfig`] and [`SessionRole`], then
//!   drive it with [`Session::new`] and [`Session::handle`].
//! - Inspect emitted [`Action`] values (`Send`, `Deliver`, `Persist`, `Close`, `Notify`) and the
//!   supporting [`SessionNotice`], [`PersistRecord`], [`OutboundPhase`], and [`StoredOutbound`]
//!   types.
//! - Limits and defaults such as [`DEFAULT_RECEIVE_MAXIMUM`] and [`DEFAULT_SEND_QUOTA`] are
//!   re-exported at the crate root.
//!
//! All supported items are available from the crate root; no submodules are public.
//!
//! # Features and no_std
//!
//! `std` is enabled by default. `--no-default-features` builds `#![no_std]` with `alloc`; the
//! injected time types ([`Instant`], [`Duration`]) remain available from this crate root.
//!
//! # Errors and compatibility
//!
//! Protocol violations surface as [`SessionError`] from validation and control helpers; shutdown
//! decisions are returned as [`CloseReason`] actions. Public enums are `#[non_exhaustive]`;
//! downstream matches need a wildcard arm.
//!
//! # Examples
//!
//! ```
//! use bytes::Bytes;
//! use mqtt_proto::{Packet, Publish, QoS, TopicName};
//! use mqtt_session::{Action, Event, Instant, Session, SessionConfig, SessionRole};
//!
//! let now = Instant::now();
//! let mut session = Session::new(SessionConfig::new(SessionRole::Server));
//! let actions = session.handle(
//!     Event::Inbound(Packet::Publish(Publish::new(
//!         TopicName::new("sensors/room1").unwrap(),
//!         Bytes::from_static(b"21.5"),
//!         QoS::AtMostOnce,
//!     ))),
//!     now,
//! );
//! assert!(actions.iter().any(|action| matches!(action, Action::Deliver(_))));
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

mod error;
mod session;
mod time;

pub use error::SessionError;
pub use mqtt_proto::DEFAULT_RECEIVE_MAXIMUM;
pub use session::{
    Action, CloseReason, ControlKind, DEFAULT_SEND_QUOTA, Event, OutboundPhase, PersistRecord,
    Session, SessionConfig, SessionNotice, SessionRole, StoredOutbound,
};
pub use time::{Duration, Instant};
