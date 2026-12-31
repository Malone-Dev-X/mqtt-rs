//! mqtt-router: MQTT subscription trie and shared-subscription selection.
//!
//! Pure matching logic with no I/O or async runtime dependency beyond `parking_lot` locks.
//! Registration writes are rare; [`Router`] holds a read-optimized trie, matches topics in O(L)
//! structured traversal, and selects one member per shared subscription group according to
//! [`SharedStrategy`].
//!
//! # Entry points
//!
//! - [`Router`] exposes [`Router::subscribe`], [`Router::unsubscribe`],
//!   [`Router::unsubscribe_all`], [`Router::client_filters`], [`Router::client_subscriptions`],
//!   [`Router::recipients`], and [`Router::match_into`] for caller-buffer hot paths using
//!   [`RecipientBuffers`].
//! - [`SubscribeEntry`] registers a client, validated `mqtt_proto` filter, options, and optional
//!   shared group; [`Recipient`] and [`RouteMatch`] describe matched routes.
//!
//! All supported items are available from the crate root; no submodules are public.
//!
//! Retained messages live in the broker, not here. Matching rules: `#` matches the parent and
//! deeper levels, `+` matches one level, `$` topics are immune to first-level wildcards, and one
//! member is selected per shared group.
//!
//! # Errors and compatibility
//!
//! Router entry points are infallible because subscriptions take already-validated `mqtt_proto`
//! values; validate filters and topics at the protocol layer. Public enums are `#[non_exhaustive]`;
//! downstream matches need a wildcard arm.
//!
//! # Examples
//!
//! ```
//! use mqtt_proto::{QoS, SubscribeOptions, TopicFilter, TopicName};
//! use mqtt_router::{Router, SharedStrategy, SubscribeEntry};
//!
//! let router = Router::new(SharedStrategy::RoundRobin);
//! router.subscribe(SubscribeEntry {
//!     client_id: "sensor-reader".into(),
//!     filter: TopicFilter::new("sensors/+/temperature").unwrap(),
//!     options: SubscribeOptions::new(QoS::AtMostOnce),
//!     shared_group: None,
//! });
//! let recipients = router.recipients(&TopicName::new("sensors/room1/temperature").unwrap());
//! assert_eq!(recipients.len(), 1);
//! assert_eq!(recipients[0].client_id, "sensor-reader");
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod buffers;
mod trie;

pub use buffers::RecipientBuffers;

use std::collections::HashMap;

use parking_lot::{Mutex, RwLock};

use crate::trie::{Sub, Trie};
use mqtt_proto::packet::SubscribeOptions;
use mqtt_proto::topic::{TopicFilter, TopicName};

pub use trie::{Match as RouteMatch, Recipient};

/// Shared-group selection strategy (default round-robin; configurable sticky/random).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SharedStrategy {
    /// Round-robin (default).
    RoundRobin,
    /// Sticky (topic hash selects the same member).
    Sticky,
}

/// Subscription registration parameters.
#[derive(Debug, Clone)]
pub struct SubscribeEntry {
    /// Client identifier subscribing.
    pub client_id: String,
    /// Validated topic filter.
    pub filter: TopicFilter,
    /// Requested subscription options.
    pub options: SubscribeOptions,
    /// Shared group name (None = normal subscription).
    pub shared_group: Option<String>,
}

/// Router: `RwLock<Trie>` snapshot (frequent reads, rare writes).
///
/// # Examples
///
/// ```
/// use mqtt_proto::packet::SubscribeOptions;
/// use mqtt_proto::topic::{TopicFilter, TopicName};
/// use mqtt_proto::QoS;
/// use mqtt_router::{Router, SharedStrategy, SubscribeEntry};
///
/// let router = Router::new(SharedStrategy::RoundRobin);
/// router.subscribe(SubscribeEntry {
///     client_id: "sensor-reader".into(),
///     filter: TopicFilter::new("sensors/+").unwrap(),
///     options: SubscribeOptions::new(QoS::AtMostOnce),
///     shared_group: None,
/// });
/// let recipients = router.recipients(&TopicName::new("sensors/room1").unwrap());
/// assert_eq!(recipients.len(), 1);
/// assert_eq!(recipients[0].client_id, "sensor-reader");
/// ```
#[derive(Debug)]
pub struct Router {
    trie: RwLock<Trie>,
    /// Round-robin counters per (group, filter), so groups do not share a cursor.
    rr_counters: Mutex<HashMap<(String, String), u64>>,
    strategy: SharedStrategy,
}

impl Router {
    /// Create a router with the given shared-group selection strategy.
    #[must_use]
    pub fn new(strategy: SharedStrategy) -> Self {
        Self {
            trie: RwLock::new(Trie::new()),
            rr_counters: Mutex::new(HashMap::new()),
            strategy,
        }
    }

    /// Register a subscription.
    pub fn subscribe(&self, entry: SubscribeEntry) {
        self.subscribe_with_generation(entry, 0);
    }

    /// Register routes owned by one session incarnation, captured with the match snapshot.
    pub fn subscribe_with_generation(&self, entry: SubscribeEntry, generation: u64) {
        let sub = Sub {
            client_id: entry.client_id,
            generation,
            options: entry.options,
            shared_group: entry.shared_group,
        };
        self.trie.write().subscribe(&entry.filter, sub);
    }

    /// Unsubscribe.
    pub fn unsubscribe(&self, filter: &TopicFilter, client_id: &str, group: Option<&str>) -> bool {
        let mut vacated = Vec::new();
        let removed = self
            .trie
            .write()
            .unsubscribe(filter, client_id, group, &mut vacated);
        self.remove_shared_counters(&vacated);
        removed
    }

    /// Clear a client's subscriptions on session end.
    pub fn unsubscribe_all(&self, client_id: &str) {
        let mut vacated = Vec::new();
        self.trie.write().unsubscribe_all(client_id, &mut vacated);
        self.remove_shared_counters(&vacated);
    }

    /// Remove only routes owned by the discarded session incarnation.
    pub fn unsubscribe_generation(&self, client_id: &str, generation: u64) {
        let mut vacated = Vec::new();
        self.trie
            .write()
            .unsubscribe_generation(client_id, generation, &mut vacated);
        self.remove_shared_counters(&vacated);
    }

    fn remove_shared_counters(&self, vacated: &[(String, String)]) {
        if vacated.is_empty() || !matches!(self.strategy, SharedStrategy::RoundRobin) {
            return;
        }
        let mut counters = self.rr_counters.lock();
        for key in vacated {
            counters.remove(key);
        }
    }

    /// List a client's current filters (session persistence/restoration).
    #[must_use]
    pub fn client_filters(&self, client_id: &str) -> Vec<String> {
        self.trie.read().client_filters(client_id)
    }

    /// Complete wire subscriptions, including options and empty topic levels.
    #[must_use]
    pub fn client_subscriptions(&self, client_id: &str) -> Vec<mqtt_proto::packet::SubRequest> {
        self.trie.read().client_subscriptions(client_id)
    }

    /// Match a topic and select shared-group members.
    #[must_use]
    pub fn recipients(&self, topic: &TopicName) -> Vec<Recipient> {
        let mut buf = RecipientBuffers::new();
        let _ = self.match_into(topic, &mut buf);
        buf.take_recipients()
    }
}

#[cfg(test)]
mod tests;
