use bytes::Bytes;
use dashmap::DashMap;
use mqtt_proto::{TopicFilter, TopicName, properties::Properties};
use std::{
    sync::{
        RwLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};

use super::StoreResult;

#[cfg(test)]
mod tests;

/// Retained message stored for a topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetainedMessage {
    /// Retained topic name.
    pub topic: TopicName,
    /// Retained payload bytes.
    pub payload: Bytes,
    /// Retained publication QoS.
    pub qos: u8,
    /// Absolute expiry deadline, if any.
    pub expiry_at: Option<Instant>,
    /// MQTT 5 properties.
    pub properties: Properties,
}

/// Retained-store budgets; zero disables the corresponding dimension.
#[derive(Debug, Clone, Copy, Default)]
pub struct RetainedLimits {
    /// Maximum number of retained topics. Zero disables the entry limit.
    pub max_entries: usize,
    /// Maximum charged data bytes. Zero disables the byte limit.
    pub max_bytes: usize,
}

impl RetainedMessage {
    pub(crate) fn from_delivery(
        message: &mqtt_proto::Message,
        expiry_at: Option<Instant>,
    ) -> Option<Self> {
        // A zero Message Expiry Interval is already expired when stored: retained state
        // becomes absent (replacing any previous value) instead of occupying quota until sweep.
        let live = expiry_at.is_none_or(|at| at > Instant::now());
        (!message.payload.is_empty() && live).then(|| {
            Self::new(
                message.topic.clone(),
                message.payload.clone(),
                message.qos as u8,
            )
            .expiry_at(expiry_at)
            .properties(message.properties.clone())
        })
    }
    /// Create a retained message with no expiry and empty properties.
    #[must_use]
    pub fn new(topic: TopicName, payload: Bytes, qos: u8) -> Self {
        Self {
            topic,
            payload,
            qos,
            expiry_at: None,
            properties: Properties::new(),
        }
    }

    /// Set the absolute expiry deadline.
    #[must_use]
    pub fn expiry_at(mut self, expiry_at: Option<Instant>) -> Self {
        self.expiry_at = expiry_at;
        self
    }

    /// Set the MQTT 5 properties.
    #[must_use]
    pub fn properties(mut self, properties: Properties) -> Self {
        self.properties = properties;
        self
    }

    /// Reusable content bytes, counted identically in admission and cleanup.
    #[must_use]
    pub fn charged_bytes(&self) -> usize {
        super::retained_data_bytes(&self.topic, &self.payload, &self.properties)
    }
}

/// Post-replacement `(entries, bytes)` when the limits allow it.
pub(crate) fn replacement_totals(
    limits: RetainedLimits,
    entries: usize,
    bytes: usize,
    old_bytes: Option<usize>,
    new_bytes: Option<usize>,
) -> Option<(usize, usize)> {
    let entries = entries
        .saturating_sub(usize::from(old_bytes.is_some()))
        .checked_add(usize::from(new_bytes.is_some()))?;
    let bytes = bytes
        .saturating_sub(old_bytes.unwrap_or(0))
        .checked_add(new_bytes.unwrap_or(0))?;
    let fits = (limits.max_entries == 0 || entries <= limits.max_entries)
        && (limits.max_bytes == 0 || bytes <= limits.max_bytes);
    fits.then_some((entries, bytes))
}

pub(crate) fn replacement_fits(
    limits: RetainedLimits,
    entries: usize,
    bytes: usize,
    old_bytes: Option<usize>,
    new_bytes: Option<usize>,
) -> bool {
    replacement_totals(limits, entries, bytes, old_bytes, new_bytes).is_some()
}

/// Fallible retained-message storage with budget enforcement.
pub trait RetainedStore: Send + Sync + 'static {
    /// Check whether a new or replacement retained value would fit within the configured budget,
    /// without mutating the store.
    fn can_set(&self, topic: &TopicName, message: &RetainedMessage) -> StoreResult<bool>;
    /// Insert or replace a retained message; `None` deletes it.
    fn set(&self, topic: &TopicName, message: Option<RetainedMessage>) -> StoreResult<()>;
    /// Look up the retained message for an exact topic.
    fn get(&self, topic: &TopicName) -> StoreResult<Option<RetainedMessage>>;
    /// Return retained messages matching a filter.
    fn matching(&self, filter: &TopicFilter) -> StoreResult<Vec<RetainedMessage>>;
    /// Return all retained messages, including `$`-prefixed system topics.
    fn list(&self) -> StoreResult<Vec<RetainedMessage>>;
    /// Remove expired retained messages and return the number removed.
    fn purge_expired_retained(&self, now: Instant) -> StoreResult<usize>;
}

/// Keeps retained mutation reads and writes behind one synchronization point so a rejection cannot race a sweep or another publisher.
#[derive(Debug)]
pub struct InMemoryRetainedStore {
    retained: DashMap<String, RetainedMessage>,
    /// Charged bytes, maintained incrementally under `admission`.
    bytes: AtomicUsize,
    admission: RwLock<()>,
    limits: RetainedLimits,
}

impl Default for InMemoryRetainedStore {
    fn default() -> Self {
        Self::with_limits(RetainedLimits::default())
    }
}

impl InMemoryRetainedStore {
    /// Create an empty store with the given budgets.
    #[must_use]
    pub fn with_limits(limits: RetainedLimits) -> Self {
        Self {
            retained: DashMap::new(),
            bytes: AtomicUsize::new(0),
            admission: RwLock::new(()),
            limits,
        }
    }

    fn mutate(&self, topic: &TopicName, message: Option<RetainedMessage>) -> StoreResult<()> {
        let _guard = self.admission.write().map_err(super::poisoned)?;
        let entries = self.retained.len();
        let bytes = self.bytes.load(Ordering::Relaxed);
        let old = self.retained.get(topic.as_str());
        let Some((_, next_bytes)) = replacement_totals(
            self.limits,
            entries,
            bytes,
            old.as_ref().map(|entry| entry.value().charged_bytes()),
            message.as_ref().map(RetainedMessage::charged_bytes),
        ) else {
            return Err(crate::error::BrokerError::RetainedQuota);
        };
        drop(old);
        match message {
            Some(message) => {
                self.retained.insert(topic.as_str().to_owned(), message);
            }
            None => {
                self.retained.remove(topic.as_str());
            }
        }
        self.bytes.store(next_bytes, Ordering::Relaxed);
        Ok(())
    }
}

impl RetainedStore for InMemoryRetainedStore {
    fn can_set(&self, topic: &TopicName, message: &RetainedMessage) -> StoreResult<bool> {
        let _guard = self.admission.read().map_err(super::poisoned)?;
        let entries = self.retained.len();
        let bytes = self.bytes.load(Ordering::Relaxed);
        let old = self.retained.get(topic.as_str());
        Ok(replacement_fits(
            self.limits,
            entries,
            bytes,
            old.as_ref().map(|entry| entry.value().charged_bytes()),
            Some(message.charged_bytes()),
        ))
    }

    fn set(&self, topic: &TopicName, message: Option<RetainedMessage>) -> StoreResult<()> {
        self.mutate(topic, message)
    }

    fn get(&self, topic: &TopicName) -> StoreResult<Option<RetainedMessage>> {
        Ok(self.retained.get(topic.as_str()).map(|entry| entry.clone()))
    }

    fn matching(&self, filter: &TopicFilter) -> StoreResult<Vec<RetainedMessage>> {
        Ok(self
            .retained
            .iter()
            .filter(|entry| filter.matches(&entry.value().topic))
            .map(|entry| entry.value().clone())
            .collect())
    }

    fn list(&self) -> StoreResult<Vec<RetainedMessage>> {
        Ok(self
            .retained
            .iter()
            .map(|entry| entry.value().clone())
            .collect())
    }

    fn purge_expired_retained(&self, now: Instant) -> StoreResult<usize> {
        let _guard = self.admission.write().map_err(super::poisoned)?;
        let before = self.retained.len();
        let mut freed = 0usize;
        self.retained.retain(|_, message| {
            let expired = message.expiry_at.is_some_and(|at| at <= now);
            if expired {
                freed = freed.saturating_add(message.charged_bytes());
            }
            !expired
        });
        let bytes = self.bytes.load(Ordering::Relaxed);
        self.bytes
            .store(bytes.saturating_sub(freed), Ordering::Relaxed);
        Ok(before - self.retained.len())
    }
}
