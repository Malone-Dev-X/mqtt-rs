//! Fallible session, exchange, and retained storage.
//!
//! A successful write means the selected backend committed it. Callers must stop
//! dependent protocol actions on error. Memory storage is not crash-persistent.

mod messages;
pub(crate) mod observed;
mod offline;
#[cfg(feature = "redb-store")]
pub(crate) mod publication;
mod retained;
mod session;

pub use messages::{InMemoryMessageStore, MessageStore};
pub(crate) use offline::OfflineQueue;
pub use offline::{OfflineLimits, StoredOffline};
#[cfg(feature = "redb-store")]
pub(crate) use retained::replacement_fits;
pub use retained::{InMemoryRetainedStore, RetainedLimits, RetainedMessage, RetainedStore};
pub use session::{InMemorySessionStore, SessionStore, StoredSession, StoredWill};

/// Result type for broker storage operations.
pub type StoreResult<T> = Result<T, crate::error::BrokerError>;

/// Charged bytes of an offline message: topic, payload, and encoded properties.
pub(crate) fn offline_data_bytes(message: &mqtt_proto::Message) -> usize {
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

/// Reusable retained-message content charged against the budget, excluding backend framing and allocator slack.
pub(crate) fn retained_data_bytes(
    topic: &mqtt_proto::TopicName,
    payload: &[u8],
    properties: &mqtt_proto::properties::Properties,
) -> usize {
    let properties = if properties.is_empty() {
        0
    } else {
        mqtt_codec::properties_to_bytes(properties).len()
    };
    topic
        .as_str()
        .len()
        .saturating_add(payload.len())
        .saturating_add(properties)
}

fn poisoned<T>(_: std::sync::PoisonError<T>) -> crate::error::BrokerError {
    crate::error::BrokerError::Store(crate::error::BrokerStoreError::LockPoisoned)
}
