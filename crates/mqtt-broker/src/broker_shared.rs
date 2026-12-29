//! Shared state consumed by connection actors and listener tasks.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;

use mqtt_router::Router;

use crate::auth::{Acl, Authenticator};
use crate::config::BrokerConfig;
use crate::registry::Registry;
use crate::store::{MessageStore, RetainedStore, SessionStore};

mod builder;
mod factory;
mod security;
pub use builder::BrokerSharedBuilder;
pub use factory::{default_shared, shared_with_backend};
pub(crate) use security::RuntimeSecurity;

#[cfg(test)]
mod tests;

/// Shared broker state (read-only references shared across connections).
pub struct BrokerShared {
    pub(crate) shutdown: tokio::sync::watch::Sender<bool>,
    pub(crate) connection_slots: Arc<tokio::sync::Semaphore>,
    pub(crate) handshake_slots: Arc<tokio::sync::Semaphore>,
    pub(crate) pending_wills: crate::actor::will::PendingWills,
    #[cfg(feature = "redb-store")]
    pub(crate) recovery_store: Option<RecoveryStore>,
    /// Resolved broker configuration.
    pub config: BrokerConfig,
    /// Shared subscription router.
    pub router: Arc<Router>,
    /// Active connection registry.
    pub registry: Arc<Registry>,
    /// Persistent session store.
    pub sessions: Arc<dyn SessionStore>,
    /// Outbound/inbound exchange and offline message store.
    pub messages: Arc<dyn MessageStore>,
    /// Retained message store.
    pub retained: Arc<dyn RetainedStore>,
    /// Off-thread store boundary: inline for the memory backend, bounded
    /// `spawn_blocking` for the redb backend. The actor uses `off` so blocking store I/O
    /// never runs on the async worker.
    pub(crate) off: crate::store_offthread::OffStores,
    /// Dedicated redb store thread (mechanism a); owns the generation-aware/Will/notification
    /// subsystem off the async worker. Present only for the redb backend.
    #[cfg(feature = "redb-store")]
    pub(crate) store_thread: Option<crate::store_thread::StoreThread>,
    /// Global ingress PUBLISH rate limiter; a no-op when its rate is unset (0).
    pub(crate) publish_rate_limiter: Mutex<crate::rate_limit::TokenBucket>,
    /// Authenticator active at startup (kept for API compatibility; runtime lookups use policy snapshot).
    pub auth: Arc<dyn Authenticator>,
    /// ACL active at startup (kept for API compatibility; runtime lookups use policy snapshot).
    pub acl: Arc<dyn Acl>,
    /// Explicitly injected global authenticator; persists across reloads and overrides config files.
    pub(crate) injected_global_auth: Option<Arc<dyn Authenticator>>,
    /// Explicitly injected global ACL; persists across reloads and overrides config files.
    pub(crate) injected_global_acl: Option<Arc<dyn Acl>>,
    /// Explicitly injected per-listener authenticators; persist across reloads.
    pub(crate) injected_listener_auth: std::collections::HashMap<String, Arc<dyn Authenticator>>,
    listener_security: std::sync::RwLock<RuntimeSecurity>,
    tls_slots:
        std::sync::RwLock<std::collections::HashMap<String, mqtt_transport::TlsAcceptorSlot>>,
    /// Cumulative received-message count ($SYS/broker/messages/received).
    pub sys_messages_recv: AtomicU64,
    /// Cumulative sent-message count ($SYS/broker/messages/sent).
    pub sys_messages_sent: AtomicU64,
    /// Cumulative received-byte count ($SYS/broker/bytes/received).
    pub sys_bytes_recv: AtomicU64,
    /// Cumulative sent-byte count ($SYS/broker/bytes/sent).
    pub sys_bytes_sent: AtomicU64,
}

#[cfg(feature = "redb-store")]
pub(crate) struct RecoveryStore {
    db: crate::store_redb::RedbStore,
    handles: crate::store_redb::RedbStoreSet,
}

impl BrokerShared {
    /// Run a blocking `SessionStore` operation off the async worker (bounded redb). Captures the
    /// current `sessions` handle so post-construction replacements are respected.
    pub(crate) async fn sessions_off_thread<T, F>(&self, f: F) -> crate::store::StoreResult<T>
    where
        T: Send + 'static,
        F: FnOnce(&dyn SessionStore) -> crate::store::StoreResult<T> + Send + 'static,
    {
        let sessions = Arc::clone(&self.sessions);
        self.off.run(move || f(sessions.as_ref())).await
    }

    /// Commit one staged publication phase through the built-in redb transaction path.
    #[cfg(feature = "redb-store")]
    pub(crate) async fn commit_publication_batch(
        &self,
        batch: crate::store::publication::DurableBatch,
    ) -> crate::store::StoreResult<crate::store::publication::BatchOutcome> {
        let Some(store) = self.recovery_db().cloned() else {
            return Err(crate::error::BrokerError::Store(
                "atomic publication store unavailable".into(),
            ));
        };
        let result = self.off.run(move || store.commit_publication(batch)).await;
        result.inspect_err(|_| {
            crate::metrics::incr_counter(
                "mqtt_store_errors_total",
                &[
                    ("store", "message".into()),
                    ("operation", "publication_batch".into()),
                ],
            );
        })
    }

    // Public store handles can be replaced after construction. Never bypass replacements.
    #[cfg(feature = "redb-store")]
    pub(crate) fn recovery_db(&self) -> Option<&crate::store_redb::RedbStore> {
        let store = self.recovery_store.as_ref()?;
        let (sessions, messages, retained) = &store.handles;
        (Arc::ptr_eq(sessions, &self.sessions)
            && Arc::ptr_eq(messages, &self.messages)
            && Arc::ptr_eq(retained, &self.retained))
        .then_some(&store.db)
    }
    /// The dedicated redb store thread, only when the recovery subsystem is active
    /// (i.e. [`BrokerShared::recovery_db`] is `Some`). All generation-aware / Will /
    /// notification blocking I/O routes through it, off the async worker.
    #[cfg(feature = "redb-store")]
    pub(crate) fn recovery_db_thread(&self) -> Option<&crate::store_thread::StoreThread> {
        self.store_thread
            .as_ref()
            .filter(|_| self.recovery_db().is_some())
    }
    /// Stop acceptance and ask listener-owned connection tasks to finish.
    ///
    /// The store thread is *not* stopped here: connection tasks still write their final
    /// session snapshot during cleanup, and those requests are queued behind any early stop
    /// (FIFO). `Inner::drop` stops and joins it once the last handle is gone.
    pub fn request_shutdown(&self) {
        self.shutdown.send_replace(true);
        self.registry.shutdown_all();
    }

    /// Whether shutdown has been requested.
    #[must_use]
    pub fn is_shutting_down(&self) -> bool {
        *self.shutdown.borrow()
    }

    pub(crate) async fn stopping(&self) {
        let mut shutdown = self.shutdown.subscribe();
        while !*shutdown.borrow_and_update() {
            if shutdown.changed().await.is_err() {
                break;
            }
        }
    }
}
