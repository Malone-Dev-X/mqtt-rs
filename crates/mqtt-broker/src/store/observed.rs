//! Count errors at the store boundary, once per call, including custom backends.

use super::{RetainedMessage, RetainedStore, SessionStore, StoreResult, StoredSession};
use mqtt_proto::{TopicFilter, TopicName};
use std::sync::Arc;
use std::time::Instant;

mod messages;

pub(crate) struct Observed<T: ?Sized>(pub(crate) Arc<T>);

pub(crate) fn checked<T>(
    result: StoreResult<T>,
    store: &'static str,
    operation: &'static str,
) -> StoreResult<T> {
    result.inspect_err(|_| {
        crate::metrics::incr_counter(
            "mqtt_store_errors_total",
            &[("store", store.into()), ("operation", operation.into())],
        );
    })
}

impl SessionStore for Observed<dyn SessionStore> {
    fn save_will(&self, will: &super::StoredWill) -> StoreResult<()> {
        checked(self.0.save_will(will), "session", "save_will")
    }
    fn delete_will(&self, id: &str) -> StoreResult<()> {
        checked(self.0.delete_will(id), "session", "delete_will")
    }
    fn list_wills(&self) -> StoreResult<Vec<super::StoredWill>> {
        checked(self.0.list_wills(), "session", "list_wills")
    }
    fn save_session(&self, session: &StoredSession) -> StoreResult<()> {
        checked(self.0.save_session(session), "session", "save")
    }
    fn load_session(&self, id: &str) -> StoreResult<Option<StoredSession>> {
        checked(self.0.load_session(id), "session", "load")
    }
    fn delete_session(&self, id: &str) -> StoreResult<()> {
        checked(self.0.delete_session(id), "session", "delete")
    }
    fn expired_sessions(&self, now: Instant) -> StoreResult<Vec<String>> {
        checked(self.0.expired_sessions(now), "session", "expired")
    }
    fn list_sessions(&self) -> StoreResult<Vec<StoredSession>> {
        let sessions = checked(self.0.list_sessions(), "session", "list")?;
        crate::metrics::set_gauge("mqtt_persistent_sessions", sessions.len() as f64);
        Ok(sessions)
    }
}

impl RetainedStore for Observed<dyn RetainedStore> {
    fn can_set(&self, topic: &TopicName, message: &RetainedMessage) -> StoreResult<bool> {
        checked(self.0.can_set(topic, message), "retained", "can_set")
    }
    fn set(&self, topic: &TopicName, message: Option<RetainedMessage>) -> StoreResult<()> {
        checked(self.0.set(topic, message), "retained", "set")
    }
    fn get(&self, topic: &TopicName) -> StoreResult<Option<RetainedMessage>> {
        checked(self.0.get(topic), "retained", "get")
    }
    fn matching(&self, filter: &TopicFilter) -> StoreResult<Vec<RetainedMessage>> {
        checked(self.0.matching(filter), "retained", "matching")
    }
    fn list(&self) -> StoreResult<Vec<RetainedMessage>> {
        checked(self.0.list(), "retained", "list")
    }
    fn purge_expired_retained(&self, now: Instant) -> StoreResult<usize> {
        checked(self.0.purge_expired_retained(now), "retained", "purge")
    }
}
