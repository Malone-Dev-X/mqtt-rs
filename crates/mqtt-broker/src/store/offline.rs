use std::collections::VecDeque;
use std::time::Instant;

use mqtt_proto::Message;

/// An already-routed message awaiting an outbound protocol exchange.
#[derive(Debug, Clone)]
pub struct StoredOffline {
    /// Monotonic queue sequence number.
    pub sequence: u64,
    /// Queued application message.
    pub message: Message,
    /// Absolute expiry deadline, if any.
    pub expiry_at: Option<Instant>,
}

/// Admission limits and overflow policy for one offline queue.
#[derive(Debug, Clone, Copy)]
pub struct OfflineLimits {
    /// Entry limit.
    pub max_entries: usize,
    /// Charged byte limit.
    pub max_bytes: usize,
    /// Whether to evict the oldest entry instead of rejecting new entries.
    pub drop_old: bool,
}

/// Bounded offline queue with an incrementally maintained byte count.
///
/// `entries` is private so every mutation goes through a method that keeps
/// `bytes` exact; direct field edits would silently drift the budget.
#[derive(Debug, Default)]
pub(crate) struct OfflineQueue {
    next_sequence: u64,
    entries: VecDeque<StoredOffline>,
    bytes: usize,
}

impl OfflineQueue {
    #[cfg(feature = "redb-store")]
    pub(crate) fn with_next_sequence(next_sequence: u64) -> Self {
        Self {
            next_sequence,
            ..Self::default()
        }
    }

    #[cfg(feature = "redb-store")]
    pub(crate) fn next_sequence(&self) -> u64 {
        self.next_sequence
    }

    pub(crate) fn front(&self) -> Option<&StoredOffline> {
        self.entries.front()
    }

    #[cfg(feature = "redb-store")]
    pub(crate) fn back(&self) -> Option<&StoredOffline> {
        self.entries.back()
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[cfg(feature = "redb-store")]
    pub(crate) fn iter(&self) -> impl Iterator<Item = &StoredOffline> {
        self.entries.iter()
    }

    /// Charged bytes of all queued messages; kept exact by every mutation.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn pop_front(&mut self) -> Option<StoredOffline> {
        let entry = self.entries.pop_front()?;
        self.bytes = self.bytes.saturating_sub(message_bytes(&entry.message));
        Some(entry)
    }

    pub(crate) fn push_back(&mut self, entry: StoredOffline) {
        self.bytes = self.bytes.saturating_add(message_bytes(&entry.message));
        self.entries.push_back(entry);
    }

    /// Keep entries matching `f` and recompute the byte count from the survivors.
    pub(crate) fn retain(&mut self, mut f: impl FnMut(&StoredOffline) -> bool) {
        let mut bytes = 0usize;
        self.entries.retain(|entry| {
            let keep = f(entry);
            if keep {
                bytes = bytes.saturating_add(message_bytes(&entry.message));
            }
            keep
        });
        self.bytes = bytes;
    }

    pub(crate) fn push(
        &mut self,
        message: &Message,
        expiry_at: Option<Instant>,
        limits: OfflineLimits,
    ) -> bool {
        let size = message_bytes(message);
        if limits.max_entries == 0 || size > limits.max_bytes {
            return false;
        }
        while self.len() >= limits.max_entries
            || self.bytes().saturating_add(size) > limits.max_bytes
        {
            if !limits.drop_old {
                return false;
            }
            if self.pop_front().is_none() {
                break;
            }
        }
        let Some(next) = self.next_sequence.checked_add(1) else {
            return false;
        };
        self.push_back(StoredOffline {
            sequence: self.next_sequence,
            message: message.clone(),
            expiry_at,
        });
        self.next_sequence = next;
        true
    }
}

#[cfg(test)]
mod tests;

fn message_bytes(message: &Message) -> usize {
    let properties = if message.properties.is_empty() {
        0
    } else {
        mqtt_codec::properties_to_bytes(&message.properties).len()
    };
    message
        .topic
        .as_str()
        .len()
        .saturating_add(message.payload.len())
        .saturating_add(properties)
}
