//! mqtt-session: protocol state machine for one connection.
//!
//! **Purity requirement**: no I/O, networking, or tokio; time is always injected
//! (`handle(&mut self, ev: Event, now: Instant)`); concurrency primitives are exempt.
//! Events in, actions out; upper layers (broker/client Actors) execute `Vec<Action>`.
//!
//! **no_std**: `std` by default; `--no-default-features` uses `alloc` (ADR-0016),
//! with time types from [`time`] (`std::time` with std; minimal nanosecond types without).

#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

pub mod error;
pub mod session;
pub mod time;

pub use error::SessionError;
pub use session::{Action, CloseReason, Event, Session, SessionConfig, SessionRole};
pub use time::{Duration, Instant};
