//! Store operations submitted to the dedicated redb thread.
//!
//! Each method is a thin command wrapper: it captures the inputs by value and hands a closure
//! to [`StoreThread::request`], which preserves FIFO order against the single-writer store.

use std::time::Instant;

use super::StoreThread;
use crate::store::{OfflineLimits, StoreResult, StoredSession, StoredWill};
use crate::store_redb::{
    notifications::{Notification, NotificationLimits},
    will_commit::{WillCommit, WillTarget},
};

impl StoreThread {
    /// Allocate a new session/Will generation (blocking redb write, off the async worker).
    pub(crate) async fn allocate_generation(&self) -> StoreResult<u64> {
        self.request(|store| store.allocate_generation()).await
    }

    /// Generation-aware session write; `false` when the generation no longer owns the session.
    pub(crate) async fn save_owned_session(
        &self,
        session: &StoredSession,
        create: bool,
    ) -> StoreResult<bool> {
        let session = session.clone();
        self.request(move |store| store.save_owned_session(&session, create))
            .await
    }

    /// Generation-aware session destroy; `false` when the generation did not own it.
    pub(crate) async fn destroy_session(
        &self,
        client_id: &str,
        generation: u64,
    ) -> StoreResult<bool> {
        let client_id = client_id.to_string();
        self.request(move |store| store.destroy_session(&client_id, generation))
            .await
    }

    pub(crate) async fn has_will(&self, record: &StoredWill) -> StoreResult<bool> {
        let record = record.clone();
        self.request(move |store| store.has_will(&record)).await
    }

    pub(crate) async fn commit_will(
        &self,
        record: &StoredWill,
        targets: &[WillTarget],
        expiry: Option<Instant>,
        queue_limits: OfflineLimits,
        notification_limits: NotificationLimits,
    ) -> StoreResult<WillCommit> {
        let record = record.clone();
        let targets = targets.to_vec();
        self.request(move |store| {
            store.commit_will(&record, &targets, expiry, queue_limits, notification_limits)
        })
        .await
    }

    pub(crate) async fn cancel_will(&self, record: &StoredWill) -> StoreResult<()> {
        let record = record.clone();
        self.request(move |store| store.cancel_will(&record)).await
    }

    pub(crate) async fn claim_live(&self, key: &str) -> StoreResult<Option<Notification>> {
        let key = key.to_string();
        self.request(move |store| store.claim_live(&key)).await
    }

    pub(crate) async fn notification_batch(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> StoreResult<Vec<(String, Notification)>> {
        let after = after.map(ToOwned::to_owned);
        self.request(move |store| store.notification_batch(after.as_deref(), limit))
            .await
    }

    pub(crate) async fn discard_notification(
        &self,
        key: &str,
        generation: u64,
        version: u64,
    ) -> StoreResult<bool> {
        let key = key.to_string();
        self.request(move |store| store.discard_notification(&key, generation, version))
            .await
    }

    pub(crate) async fn ack_notification(
        &self,
        key: &str,
        generation: u64,
        version: u64,
    ) -> StoreResult<bool> {
        let key = key.to_string();
        self.request(move |store| store.ack_notification(&key, generation, version))
            .await
    }
}
