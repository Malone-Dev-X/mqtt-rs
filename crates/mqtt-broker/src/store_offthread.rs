//! Off-thread boundary for blocking store I/O.
//!
//! The redb backend (`store_redb`) does filesystem I/O (`begin_read` / `begin_write` +
//! commit/fsync) inside its synchronous store methods. When the async actor calls those on a
//! tokio worker, a burst of redb writes stalls the worker and, with it, the connection actors'
//! heartbeats (keep-alive / 1s tick / PINGREQ). This module moves that blocking I/O off the
//! async worker:
//!
//! - **memory backend** (`OffThread::inline`): run the store call directly (in-memory stores
//!   only take a cheap lock, no filesystem I/O). No `spawn_blocking`, no argument cloning.
//! - **redb backend** (`OffThread::bounded`): run one whole store transaction on tokio's
//!   blocking pool via a single `spawn_blocking` (the transaction is never split across an
//!   `await`, preserving single-transaction atomicity), with a shared semaphore bounding the
//!   number of in-flight blocking operations.
//!
//! The public store traits stay synchronous; this is a `pub(crate)` async facade the actor
//! uses both on the per-message critical path (retained write/read, offline replay/handoff, and
//! the blocking helpers `persist` / `enqueue_offline`) and on the cold paths (session
//! save/load/delete, will, expiry sweep, and the recovery lists). `JoinError` is normalised to
//! [`crate::error::BrokerStoreError::Backend`]. The generation-aware redb ownership/recovery subsystem
//! (`recovery_db()`) has its own dedicated store thread (`store_thread`); the trait-store
//! facade here covers the remaining session/message/retained paths.

use std::sync::Arc;

#[cfg(feature = "redb-store")]
use tokio::sync::Semaphore;

#[cfg(feature = "redb-store")]
use crate::error::{BrokerError, BrokerStoreError};
use crate::store::StoreResult;

mod off_stores;
#[cfg(all(test, feature = "redb-store"))]
mod tests;
pub(crate) use off_stores::OffStores;

/// Default bound on concurrent in-flight blocking store operations for the redb backend.
/// redb serialises write transactions internally, so a small bound is sufficient; it keeps a
/// write burst from exhausting the blocking pool.
#[cfg(feature = "redb-store")]
pub(crate) const STORE_OFFTHREAD_CONCURRENCY: usize = 16;

#[derive(Clone)]
pub(crate) struct OffThread {
    mode: Arc<Mode>,
}

enum Mode {
    /// Memory backend: run synchronously on the calling worker.
    Inline,
    /// redb backend: bounded `spawn_blocking`.
    #[cfg(feature = "redb-store")]
    Bounded { sem: Arc<Semaphore> },
}

impl OffThread {
    /// Memory backend (no filesystem I/O): run store calls inline.
    #[must_use]
    pub(crate) fn inline() -> Self {
        Self {
            mode: Arc::new(Mode::Inline),
        }
    }

    /// redb backend: run blocking store transactions off the async worker, bounded.
    #[cfg(feature = "redb-store")]
    #[must_use]
    pub(crate) fn bounded(concurrency: usize) -> Self {
        Self {
            mode: Arc::new(Mode::Bounded {
                sem: Arc::new(Semaphore::new(concurrency.max(1))),
            }),
        }
    }

    /// Whether store calls run inline (memory) rather than off-thread.
    #[must_use]
    pub(crate) fn is_inline(&self) -> bool {
        matches!(&*self.mode, Mode::Inline)
    }

    /// Run a blocking store transaction off the async worker (bounded mode) or inline.
    ///
    /// In bounded mode the closure must own its captures (`Send + 'static`); a `JoinError`
    /// (worker shutdown / panic) is normalised to [`crate::error::BrokerStoreError::Backend`].
    pub(crate) async fn run<T, F>(&self, f: F) -> StoreResult<T>
    where
        T: Send + 'static,
        F: FnOnce() -> StoreResult<T> + Send + 'static,
    {
        match &*self.mode {
            Mode::Inline => f(),
            #[cfg(feature = "redb-store")]
            Mode::Bounded { sem } => {
                let sem = Arc::clone(sem);
                let permit = sem.acquire_owned().await.map_err(|_| {
                    BrokerError::Store(BrokerStoreError::Opaque(
                        "store task was cancelled while acquiring a permit".to_string(),
                    ))
                })?;
                let result = tokio::task::spawn_blocking(f).await.map_err(|join| {
                    BrokerError::Store(BrokerStoreError::Backend(Box::new(join)))
                })?;
                drop(permit);
                result
            }
        }
    }
}

/// Select the off-thread mode from the configured storage backend: memory runs inline, redb runs
/// bounded off-thread.
#[must_use]
pub(crate) fn off_thread_for(config: &crate::config::BrokerConfig) -> Arc<OffThread> {
    use crate::config::StoreBackend;
    match &config.store_backend {
        StoreBackend::Memory => Arc::new(OffThread::inline()),
        StoreBackend::Redb(_) => {
            #[cfg(feature = "redb-store")]
            {
                Arc::new(OffThread::bounded(STORE_OFFTHREAD_CONCURRENCY))
            }
            #[cfg(not(feature = "redb-store"))]
            {
                // redb is unavailable; the factory errors before build. Treat as inline.
                Arc::new(OffThread::inline())
            }
        }
    }
}
