//! Connection registry: DashMap maps ClientId to ConnectionHandle.

use dashmap::DashMap;
use std::sync::Arc;
use tokio::sync::mpsc;

mod admission;
mod connection;
mod delivery;
mod delivery_queue;
pub(crate) use admission::AdmissionLease;
pub use connection::ConnectionHandle;
pub(crate) use connection::{ConnectionClose, DeliveryRefusal};
pub use delivery::QueuedPublish;
pub(crate) use delivery_queue::{DeliveryConsumer, DeliveryQueue};

/// Broker commands for connection Actors (bounded channel).
#[derive(Debug)]
#[non_exhaustive]
pub enum ConnCmd {
    /// Deliver a publication with QoS adjusted to min(publish, subscribe).
    Deliver(QueuedPublish),
    /// Wake replay of deliveries already owned by the message store.
    ReplayStored,
    /// Versioned hint for a durable Will queue; repeated hints never own messages.
    ReplayWill {
        /// Durable Will queue key.
        key: String,
        /// Session generation owning the queue.
        generation: u64,
        /// Will queue version hint.
        version: u64,
    },
    /// Server-initiated disconnect (v5 Reason).
    Disconnect(u8),
    /// Request graceful shutdown.
    Shutdown,
}

/// Active connection registry.
#[derive(Debug, Default)]
pub struct Registry {
    connections: DashMap<String, ConnectionHandle>,
    admissions: DashMap<String, Arc<tokio::sync::Mutex<()>>>,
}

impl Registry {
    pub(crate) fn shutdown_all(&self) {
        for handle in &self.connections {
            handle.shutdown();
        }
    }
    /// Create an empty connection registry.
    #[must_use]
    pub fn new() -> Self {
        Self {
            connections: DashMap::new(),
            admissions: DashMap::new(),
        }
    }

    /// Register a connection; return an existing handle for takeover closure (v5 0x8E).
    pub fn register(&self, client_id: &str, handle: ConnectionHandle) -> Option<ConnectionHandle> {
        tracing::trace!(%client_id, generation = handle.generation, instance = handle.instance_id, "connection registered");
        self.connections.insert(client_id.to_owned(), handle)
    }

    /// Get a connection handle.
    #[must_use]
    pub fn get(&self, client_id: &str) -> Option<ConnectionHandle> {
        self.connections.get(client_id).map(|h| h.clone())
    }

    /// Unregister only if the registry still holds the same session.
    pub fn remove(&self, client_id: &str, instance: &mpsc::Sender<ConnCmd>) -> bool {
        self.connections
            .remove_if(client_id, |_, handle| handle.cmd_tx.same_channel(instance))
            .is_some()
    }

    /// Current active connection count (metrics).
    #[must_use]
    pub fn len(&self) -> usize {
        self.connections.len()
    }

    pub(crate) fn snapshot(&self) -> Vec<(String, ConnectionHandle)> {
        let mut clients: Vec<(String, ConnectionHandle)> = self
            .connections
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .collect();
        clients.sort_by(|a, b| a.0.cmp(&b.0));
        clients
    }

    /// Whether the registry is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.connections.is_empty()
    }
}

#[cfg(test)]
mod tests;
