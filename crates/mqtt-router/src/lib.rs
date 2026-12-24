//! mqtt-router: subscription Trie and shared-subscription selection.
//!
//! **Purity requirement**: no I/O, networking, or tokio (except `RwLock`).
//! Matching uses O(L) structured traversal; select one shared-group member (round-robin/sticky).
//!
//! Main entry [`Router`] (`RwLock<Trie>` snapshot, frequent reads/rare writes):
//! - [`Router::subscribe`] / [`Router::unsubscribe`] / [`Router::unsubscribe_all`] add/remove subscriptions;
//! - [`Router::client_filters`] lists a client's filters for session persistence/restoration;
//! - [`Router::recipients`] matches topics and selects shared-group members; [`Router::match_into`]
//!   reuses caller-owned [`RecipientBuffers`] on the hot path;
//! - [`SubscribeEntry`] describes a subscription (client, filter, options, shared group);
//! - [`trie`] provides [`trie::Recipient`] (client, QoS, sub_ids).
//!
//! Retained messages live in the broker, not here.
//!
//! Matching: `#` matches parent and deeper levels; `+` matches one level, including empty; `$` topics
//! are immune to first-level wildcards; select one member per shared group ([`SharedStrategy`]).

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod buffers;
pub mod trie;

pub use buffers::RecipientBuffers;

use std::collections::HashMap;

use parking_lot::{Mutex, RwLock};

use crate::trie::{Recipient, Sub, Trie};
use mqtt_proto::packet::SubscribeOptions;
use mqtt_proto::topic::{TopicFilter, TopicName};

pub use trie::Match as RouteMatch;
// Access Recipient through the public trie module: mqtt_router::trie::Recipient.

/// Shared-group selection strategy (default round-robin; configurable sticky/random).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
        self.trie.write().unsubscribe(filter, client_id, group)
    }

    /// Clear a client's subscriptions on session end.
    pub fn unsubscribe_all(&self, client_id: &str) {
        self.trie.write().unsubscribe_all(client_id);
    }

    /// Remove only routes owned by the discarded session incarnation.
    pub fn unsubscribe_generation(&self, client_id: &str, generation: u64) {
        self.trie
            .write()
            .unsubscribe_generation(client_id, generation);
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
