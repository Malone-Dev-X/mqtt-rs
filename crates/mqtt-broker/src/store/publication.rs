//! Internal durable plan for one broker publication action phase.

use std::time::Instant;

use mqtt_proto::{Message, TopicName};
use mqtt_session::PersistRecord;

use super::{OfflineLimits, RetainedLimits, RetainedMessage};

/// How a retained-store mutation participates in the publication outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RetainedMode {
    /// The publication owns the retained write; refusal aborts the whole batch.
    Required,
    /// Retention is a side effect; refusal skips only this write.
    Optional,
    /// QoS 2 PUBLISH preflight: check quota without writing retained data.
    CheckOnly,
}

/// One retained-store operation carried by a publication batch.
#[derive(Debug, Clone)]
pub(crate) struct RetainedOp {
    /// Retained topic key.
    pub(crate) topic: TopicName,
    /// Replacement value; `None` deletes the retained entry.
    pub(crate) message: Option<RetainedMessage>,
    /// Failure handling and write policy.
    pub(crate) mode: RetainedMode,
    /// Budget applied to this retained store.
    pub(crate) limits: RetainedLimits,
}

/// One offline-enqueue attempt carried by a publication batch.
#[derive(Debug, Clone)]
pub(crate) struct OfflineWrite {
    /// Recipient client identifier.
    pub(crate) client_id: String,
    /// Routed message to queue.
    pub(crate) message: Message,
    /// Absolute message expiry deadline, if any.
    pub(crate) expiry_at: Option<Instant>,
    /// Recipient queue limits and overflow policy.
    pub(crate) limits: OfflineLimits,
}

/// All durable effects staged for one publication action phase.
#[derive(Debug)]
pub(crate) struct DurableBatch {
    /// Publisher connection whose exchange records are persisted.
    pub(crate) client_id: String,
    /// Exchange records in action order.
    pub(crate) persists: Vec<PersistRecord>,
    /// Retained-store mutations (at most one in current publication shapes).
    pub(crate) retains: Vec<RetainedOp>,
    /// Offline/persistent-recipient enqueue attempts.
    pub(crate) offline: Vec<OfflineWrite>,
}

impl DurableBatch {
    /// Create an empty batch for the given publisher connection.
    pub(crate) fn new(client_id: &str) -> Self {
        Self {
            client_id: client_id.to_owned(),
            persists: Vec::new(),
            retains: Vec::new(),
            offline: Vec::new(),
        }
    }

    /// Whether no durable effect needs a backend commit.
    pub(crate) fn is_empty(&self) -> bool {
        self.persists.is_empty() && self.retains.is_empty() && self.offline.is_empty()
    }
}

/// Results produced by committing a durable publication batch.
#[derive(Debug, Default)]
pub(crate) struct BatchOutcome {
    /// Required/check-only retained quota refused the whole batch.
    pub(crate) retained_rejected: bool,
    /// Optional retained write was skipped because quota refused it.
    pub(crate) retained_skipped: bool,
    /// Acceptance flags aligned with [`DurableBatch::offline`].
    pub(crate) offline_accepted: Vec<bool>,
}
