//! Subscription Trie and shared-subscription matching.
//!
//! **Purity requirement**: no channel or network knowledge; topic matching only.
//! Structured O(L) traversal (L=depth), **never a linear scan of all subscriptions**.
//!
//! Parse filter levels here (proto ensures `+` occupies a level and `#` the final level).

use std::collections::HashMap;

use mqtt_proto::TopicLevel;
use mqtt_proto::packet::SubscribeOptions;
use mqtt_proto::topic::{TopicFilter, TopicName};

/// Delivery recipient (broker maps to a connection handle).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recipient {
    /// Client receiving the match.
    pub client_id: String,
    /// Session incarnation that owned this route when matching ran.
    pub generation: u64,
    /// Subscription options for the matched filter.
    pub options: SubscribeOptions,
    /// All matching v5 Subscription Identifiers, aggregated across subscriptions.
    pub sub_ids: Vec<u32>,
}

/// Match: normal delivery or shared candidate ([`crate::Router`] selects group members).
#[derive(Debug, Clone)]
pub enum Match {
    /// Normal delivery (fanout outside groups).
    Normal(Recipient),
    /// Shared candidate: select one per (group, filter).
    Shared {
        /// Shared group name.
        group: String,
        /// Filter portion after `$share/{group}/`.
        filter: String,
        /// Candidate recipient.
        recipient: Recipient,
    },
}

/// Subscription entry stored at a terminal Trie node.
#[derive(Debug, Clone)]
pub struct Sub {
    /// Client identifier owning the subscription.
    pub client_id: String,
    /// Session incarnation that owns the subscription.
    pub generation: u64,
    /// Subscription options for this filter.
    pub options: SubscribeOptions,
    /// Shared group name (`$share/{group}/{filter}`); None for normal subscriptions.
    pub shared_group: Option<String>,
}

/// Stored subscription plus the shared-group filter text captured at subscribe time.
#[derive(Debug)]
struct Entry {
    sub: Sub,
    shared_filter: Option<String>,
}

/// Trie node.
#[derive(Debug, Default)]
struct Node {
    /// Literal children.
    literal: HashMap<String, Node>,
    /// `+` child (matches any single level).
    plus: Option<Box<Node>>,
    /// `#` subscriptions (match this and all remaining levels upon reaching this node).
    hash: Vec<Entry>,
    /// Subscriptions ending exactly at this level.
    subs: Vec<Entry>,
}

impl Node {
    fn is_empty(&self) -> bool {
        self.literal.is_empty()
            && self.plus.is_none()
            && self.hash.is_empty()
            && self.subs.is_empty()
    }
}

/// Subscription Trie.
#[derive(Debug, Default)]
pub struct Trie {
    root: Node,
}

/// Parsed filter levels, borrowed from the filter text (proto already validated them).
type Levels<'a> = Vec<TopicLevel<'a>>;

impl Trie {
    /// Create an empty subscription trie.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert a subscription (idempotent: same (client_id, filter, group) replaces options).
    pub fn subscribe(&mut self, filter: &TopicFilter, sub: Sub) {
        let levels: Levels<'_> = filter.segments().collect();
        let has_hash = levels.iter().any(|l| matches!(l, TopicLevel::Multi));
        let node = self.node_for_levels_mut(&levels);
        let bucket = if has_hash {
            &mut node.hash
        } else {
            &mut node.subs
        };
        bucket.retain(|entry| {
            !(entry.sub.client_id == sub.client_id && entry.sub.shared_group == sub.shared_group)
        });
        let shared_filter = sub
            .shared_group
            .as_ref()
            .map(|_| filter.as_str().to_owned());
        bucket.push(Entry { sub, shared_filter });
    }

    /// Remove a client's subscription; return whether removal occurred.
    pub fn unsubscribe(
        &mut self,
        filter: &TopicFilter,
        client_id: &str,
        group: Option<&str>,
    ) -> bool {
        let levels: Levels<'_> = filter.segments().collect();
        removal::remove(&mut self.root, &levels, client_id, group)
    }

    /// Remove all client subscriptions (session cleanup).
    pub fn unsubscribe_all(&mut self, client_id: &str) {
        prune(&mut self.root, client_id, None);
    }

    /// Remove only subscriptions owned by the given session incarnation.
    pub fn unsubscribe_generation(&mut self, client_id: &str, generation: u64) {
        prune(&mut self.root, client_id, Some(generation));
    }

    /// Collect a client's filter strings (session persistence).
    pub fn client_filters(&self, client_id: &str) -> Vec<String> {
        self.client_subscriptions(client_id)
            .into_iter()
            .map(|request| request.filter.as_str().to_owned())
            .collect()
    }

    /// Match a topic (O(L) structured traversal). `$` topics are immune to first-level `+`/`#`.
    pub fn recipients(&self, topic: &TopicName) -> Vec<Match> {
        let mut out = Vec::new();
        self.recipients_into(topic, &mut out);
        out
    }

    /// Reuse `out` for matching (zero-allocation hot path): clear, fill, and return its reference.
    /// Match in place using caller buffers; return `()` and let callers read `out` directly.
    pub fn recipients_into(&self, topic: &TopicName, out: &mut Vec<Match>) {
        out.clear();
        let mut levels = topic.as_str().split('/');
        let is_system = topic.is_system();
        matching::walk(&self.root, &mut levels, 0, is_system, out);
    }

    fn node_for_levels_mut(&mut self, levels: &[TopicLevel<'_>]) -> &mut Node {
        let mut node = &mut self.root;
        for lvl in levels {
            node = match lvl {
                TopicLevel::Literal(name) => node.literal.entry((*name).to_string()).or_default(),
                TopicLevel::Single => node.plus.get_or_insert_with(|| Box::new(Node::default())),
                // Terminal `#`: store here, ignore further levels (validation ensures # is final).
                TopicLevel::Multi => return node,
            };
        }
        node
    }
}

mod matching;
mod removal;
mod snapshot;

#[cfg(test)]
mod tests;

/// Recursively remove a client's subscriptions and prune empty nodes.
fn prune(node: &mut Node, client_id: &str, generation: Option<u64>) {
    let keep = |entry: &Entry| {
        entry.sub.client_id != client_id || generation.is_some_and(|g| g != entry.sub.generation)
    };
    node.subs.retain(keep);
    node.hash.retain(keep);
    for child in node.literal.values_mut() {
        prune(child, client_id, generation);
    }
    if let Some(plus) = &mut node.plus {
        prune(plus, client_id, generation);
    }
    node.literal.retain(|_, c| !c.is_empty());
    if node.plus.as_ref().is_some_and(|c| c.is_empty()) {
        node.plus = None;
    }
}
