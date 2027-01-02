//! Optional local persistence for offline publications, outbound exchanges, and subscriptions.
//!
//! The store is a versioned binary file written atomically with a checksum.
//! A missing file starts empty; malformed or unsupported files return an
//! `InvalidData` error without panicking.

mod file;
mod format;
mod state;
#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use file::{TestAbortPoint, set_test_abort_point};
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use mqtt_proto::Message;
use mqtt_proto::packet::{Publish, SubscribeOptions};
use mqtt_proto::topic::TopicFilter;
use mqtt_session::StoredOutbound;

/// Shared handle used by the connection and offline queue on one driver task.
pub(crate) type PersistenceHandle = Arc<Mutex<Persistence>>;

/// Access the shared store while recovering from a poisoned lock (no panic propagation).
pub(crate) fn lock(store: &PersistenceHandle) -> MutexGuard<'_, Persistence> {
    store.lock().unwrap_or_else(|error| error.into_inner())
}

/// A disabled handle for paths that are not configured or low-level tests.
#[cfg(test)]
pub(crate) fn disabled_handle() -> PersistenceHandle {
    Arc::new(Mutex::new(Persistence::disabled()))
}

/// One saved subscription: the complete option set is reused for re-SUBSCRIBE.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredSubscription {
    pub(crate) filter: TopicFilter,
    pub(crate) options: SubscribeOptions,
}

/// Persistent client state, or an inert empty store when no path is configured.
#[derive(Debug, Default)]
pub(crate) struct Persistence {
    path: Option<PathBuf>,
    lock_key: Option<PathBuf>,
    lock_file: Option<std::fs::File>,
    identity: [u8; format::IDENTITY_LEN],
    assigned_client_id: Option<String>,
    offline: VecDeque<Message>,
    subscriptions: Vec<StoredSubscription>,
    outbound: Vec<StoredOutbound>,
    inbound: Vec<Publish>,
}

#[cfg(test)]
use crate::config::ClientConfig;
#[cfg(test)]
use bytes::Bytes;
#[cfg(test)]
use mqtt_proto::{PacketId, QoS};
#[cfg(test)]
use mqtt_session::{OutboundPhase, PersistRecord};
#[cfg(test)]
use std::fs;
#[cfg(test)]
use std::io;
