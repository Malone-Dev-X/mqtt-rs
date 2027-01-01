//! Caller-owned routing scratch space retains its allocation lifecycle.

use crate::RouteMatch;
use crate::Router;
use crate::trie::Recipient;
use mqtt_proto::TopicName;

#[path = "resolution.rs"]
mod resolution;

/// Reusable match buffers: matches/out/normal/shared are reused across publishes
/// to avoid heap allocation in `Router::match_into`.
///
/// Normal recipients are grouped by client, generation, No Local and Retain As Published
/// so subscriptions with conflicting delivery flags never inherit another subscription's options.
#[derive(Default)]
pub struct RecipientBuffers {
    matches: Vec<RouteMatch>,
    out: Vec<Recipient>,
    normal: std::collections::HashMap<(String, u64, bool, bool), Recipient>,
    shared: std::collections::HashMap<(String, String), Vec<Recipient>>,
}

impl Router {
    /// Hot-path buffer reuse: reuse caller-owned `buf` across publishes,
    /// avoiding per-match allocation. Fill `buf.out` in place; iterate the returned reference or use `buf.take_recipients()`.
    #[must_use]
    pub fn match_into<'b>(
        &self,
        topic: &TopicName,
        buf: &'b mut RecipientBuffers,
    ) -> &'b Vec<Recipient> {
        self.trie.read().recipients_into(topic, &mut buf.matches);
        self.resolve_into(topic, buf);
        &buf.out
    }
}

#[cfg(test)]
#[path = "tests/resolution.rs"]
mod tests;

impl RecipientBuffers {
    /// Create empty buffers.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
    /// Take this round's results (empty `out` for reuse).
    #[must_use]
    pub fn take_recipients(&mut self) -> Vec<Recipient> {
        std::mem::take(&mut self.out)
    }
}
