//! Async facade over the synchronous store traits, one blocking task per whole operation.

use std::sync::Arc;
use std::time::Instant;

use mqtt_proto::packet::Publish;
use mqtt_proto::{TopicFilter, TopicName};
use mqtt_session::session::StoredOutbound;

use super::OffThread;
use crate::deliver::RoutedPublish;
use crate::store::{
    MessageStore, OfflineLimits, RetainedMessage, RetainedStore, StoreResult, StoredOffline,
};

/// Off-thread facade over the synchronous store traits for the per-message critical path. Each
/// method runs inline for the memory backend and off-thread (bounded `spawn_blocking`) for the
/// redb backend.
#[derive(Clone)]
pub(crate) struct OffStores {
    off: Arc<OffThread>,
    pub(crate) messages: Arc<dyn MessageStore>,
    pub(crate) retained: Arc<dyn RetainedStore>,
}

impl OffStores {
    #[must_use]
    pub(crate) fn new(
        off: Arc<OffThread>,
        messages: Arc<dyn MessageStore>,
        retained: Arc<dyn RetainedStore>,
    ) -> Self {
        Self {
            off,
            messages,
            retained,
        }
    }

    /// Run a blocking store transaction off the async worker (bounded redb) or inline (memory).
    /// Free-function store helpers (`persist`, `enqueue_offline`, ...) that do blocking redb I/O
    /// are wrapped with this so the async actor never executes filesystem I/O on a worker.
    pub(crate) async fn run<T, F>(&self, f: F) -> StoreResult<T>
    where
        T: Send + 'static,
        F: FnOnce() -> StoreResult<T> + Send + 'static,
    {
        self.off.run(f).await
    }

    /// Run one synchronous store call: inline for the memory backend (no cloning), or as one
    /// bounded blocking task for redb (the store handle moves into the task).
    async fn call<S, T, F>(store: &Arc<S>, off: &OffThread, f: F) -> StoreResult<T>
    where
        S: ?Sized + Send + Sync + 'static,
        T: Send + 'static,
        F: FnOnce(&S) -> StoreResult<T> + Send + 'static,
    {
        if off.is_inline() {
            return f(store);
        }
        let store = Arc::clone(store);
        off.run(move || f(&store)).await
    }

    pub(crate) async fn next_offline(&self, client_id: &str) -> StoreResult<Option<StoredOffline>> {
        let client_id = client_id.to_string();
        Self::call(&self.messages, &self.off, move |messages| {
            messages.next_offline(&client_id)
        })
        .await
    }

    pub(crate) async fn promote_offline(
        &self,
        client_id: &str,
        sequence: u64,
        state: Option<&StoredOutbound>,
    ) -> StoreResult<bool> {
        let client_id = client_id.to_string();
        let state = state.cloned();
        Self::call(&self.messages, &self.off, move |messages| {
            messages.promote_offline(&client_id, sequence, state.as_ref())
        })
        .await
    }

    pub(crate) async fn can_set(
        &self,
        topic: &TopicName,
        message: &RetainedMessage,
    ) -> StoreResult<bool> {
        let topic = topic.clone();
        let message = message.clone();
        Self::call(&self.retained, &self.off, move |retained| {
            retained.can_set(&topic, &message)
        })
        .await
    }

    pub(crate) async fn set_retained(
        &self,
        topic: &TopicName,
        message: Option<RetainedMessage>,
    ) -> StoreResult<()> {
        let topic = topic.clone();
        Self::call(&self.retained, &self.off, move |retained| {
            retained.set(&topic, message)
        })
        .await
    }

    pub(crate) async fn matching_retained(
        &self,
        filter: &TopicFilter,
    ) -> StoreResult<Vec<RetainedMessage>> {
        let filter = filter.clone();
        Self::call(&self.retained, &self.off, move |retained| {
            retained.matching(&filter)
        })
        .await
    }

    pub(crate) async fn list_retained(&self) -> StoreResult<Vec<RetainedMessage>> {
        Self::call(&self.retained, &self.off, |retained| retained.list()).await
    }

    pub(crate) async fn get_retained(
        &self,
        topic: &TopicName,
    ) -> StoreResult<Option<RetainedMessage>> {
        let topic = topic.clone();
        Self::call(&self.retained, &self.off, move |retained| {
            retained.get(&topic)
        })
        .await
    }

    pub(crate) async fn list_outbound_state(
        &self,
        client_id: &str,
    ) -> StoreResult<Vec<StoredOutbound>> {
        let client_id = client_id.to_string();
        Self::call(&self.messages, &self.off, move |messages| {
            messages.list_outbound_state(&client_id)
        })
        .await
    }

    pub(crate) async fn list_inbound(&self, client_id: &str) -> StoreResult<Vec<Publish>> {
        let client_id = client_id.to_string();
        Self::call(&self.messages, &self.off, move |messages| {
            messages.list_inbound(&client_id)
        })
        .await
    }

    pub(crate) async fn clear_offline(&self, client_id: &str) -> StoreResult<()> {
        let client_id = client_id.to_string();
        Self::call(&self.messages, &self.off, move |messages| {
            messages.clear_offline(&client_id)
        })
        .await
    }

    pub(crate) async fn purge_expired_offline(&self, now: Instant) -> StoreResult<usize> {
        Self::call(&self.messages, &self.off, move |messages| {
            messages.purge_expired_offline(now)
        })
        .await
    }

    pub(crate) async fn enqueue_recovered(
        &self,
        deliveries: &[RoutedPublish],
        expiry_at: Option<Instant>,
        limits: OfflineLimits,
    ) -> StoreResult<usize> {
        // The slice is borrowed for the whole inline call; only the blocking task needs an owner.
        if self.off.is_inline() {
            return self
                .messages
                .enqueue_recovered(deliveries, expiry_at, limits);
        }
        let messages = Arc::clone(&self.messages);
        let deliveries = deliveries.to_vec();
        self.off
            .run(move || messages.enqueue_recovered(&deliveries, expiry_at, limits))
            .await
    }

    pub(crate) async fn purge_expired_retained(&self, now: Instant) -> StoreResult<usize> {
        Self::call(&self.retained, &self.off, move |retained| {
            retained.purge_expired_retained(now)
        })
        .await
    }
}

mod batch;
