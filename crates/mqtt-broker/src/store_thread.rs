//! Dedicated redb store thread (mechanism a).
//!
//! A single long-lived OS thread owns one [`RedbStore`] and executes the generation-aware
//! ownership / Will / notification-outbox requests in **FIFO order** (single-writer atomicity).
//! The async actor submits requests over a channel and awaits a oneshot response, so no blocking
//! redb filesystem I/O runs on the async worker. This covers the `recovery_db()` subsystem that
//! still ran inline after the bounded `spawn_blocking` migration; the trait stores
//! remain on that bounded off-thread path.
//!
//! A cancelled request (dropped oneshot) or a stopped thread is normalised to
//! [`BrokerStoreError::Opaque`] — never a silent drop.

use std::sync::Arc;
use std::sync::mpsc;

use tokio::sync::oneshot;

use crate::error::{BrokerError, BrokerStoreError};
use crate::store::StoreResult;
use crate::store_redb::RedbStore;

/// A store operation boxed for the request channel (Command pattern): it owns its inputs and
/// replies through the oneshot captured in the closure.
type Op = Box<dyn FnOnce(&RedbStore) + Send>;

/// One request to the dedicated store thread: run an operation against the thread-owned store,
/// or stop the loop.
enum StoreRequest {
    Op(Op),
    Shutdown,
}

/// Handle to the dedicated redb store thread (cheap to clone; all clones share the request channel).
#[derive(Clone)]
pub(crate) struct StoreThread {
    inner: Arc<Inner>,
}

struct Inner {
    sender: mpsc::Sender<StoreRequest>,
    /// The spawned thread; stopped and joined when the last handle drops so its owned
    /// store handle is released before this one, keeping redb's single-open-per-file lock clean.
    join: std::sync::Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        // Deterministically stop the thread so it cannot outlive the last handle and hold the
        // store open. Idempotent: a second Shutdown after the thread already exited is a no-op.
        let _ = self.sender.send(StoreRequest::Shutdown);
        let handle = self.join.lock().ok().and_then(|mut guard| guard.take());
        if let Some(handle) = handle {
            let _ = handle.join();
        }
    }
}

impl StoreThread {
    /// Spawn the thread owning `store` and return a handle to submit requests to it.
    /// A spawn failure (in practice only out-of-memory) is surfaced, never panicked.
    pub(crate) fn start(store: RedbStore) -> StoreResult<StoreThread> {
        let (sender, receiver) = mpsc::channel();
        let join = std::thread::Builder::new()
            .name("redb-store".into())
            .spawn(move || {
                for request in receiver {
                    match request {
                        StoreRequest::Shutdown => break,
                        StoreRequest::Op(op) => op(&store),
                    }
                }
            })
            .map_err(|error| {
                BrokerError::Store(BrokerStoreError::Opaque(format!(
                    "dedicated redb store thread failed to start: {error}",
                )))
            })?;
        Ok(Self {
            inner: Arc::new(Inner {
                sender,
                join: std::sync::Mutex::new(Some(join)),
            }),
        })
    }

    /// Ask the thread to drain pending requests and exit. Idempotent; a later submit fails.
    /// Test-only: production stops the thread deterministically through [`Inner`]'s `Drop`.
    #[cfg(test)]
    pub(crate) fn shutdown(&self) {
        let _ = self.inner.sender.send(StoreRequest::Shutdown);
    }

    /// Quiesce: complete only after every request submitted before this call has been executed
    /// by the thread (FIFO barrier). Test-drain handle — lets a start_paused redb test wait for
    /// in-flight work to flush without stopping the thread.
    #[cfg(test)]
    pub(crate) async fn drain(&self) -> StoreResult<()> {
        self.request(|_| Ok(())).await
    }

    /// Submit `op` and await its reply. The channel preserves FIFO order, so operations run in
    /// submission order against the single-writer store.
    async fn request<T, F>(&self, op: F) -> StoreResult<T>
    where
        T: Send + 'static,
        F: FnOnce(&RedbStore) -> StoreResult<T> + Send + 'static,
    {
        let (response, reply) = oneshot::channel();
        self.submit(StoreRequest::Op(Box::new(move |store| {
            let _ = response.send(op(store));
        })))?;
        Self::await_response(reply).await
    }

    fn submit(&self, request: StoreRequest) -> Result<(), BrokerError> {
        self.inner.sender.send(request).map_err(|_| {
            BrokerError::Store(BrokerStoreError::Opaque(
                "redb store thread is stopped".to_string(),
            ))
        })
    }

    async fn await_response<T>(response: oneshot::Receiver<StoreResult<T>>) -> StoreResult<T> {
        match response.await {
            Ok(result) => result,
            // The thread could not reply (it stopped, or the reply was dropped): fail, don't drop.
            Err(_) => Err(BrokerError::Store(BrokerStoreError::Opaque(
                "redb store request was cancelled".to_string(),
            ))),
        }
    }
}

mod ops;
#[cfg(test)]
mod tests;
