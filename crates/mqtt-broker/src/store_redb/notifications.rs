//! Transactional notification ownership; durable messages remain in OFFLINE/OUTBOUND.

use super::*;
use std::time::Instant;

pub(super) mod admission;
mod records;
pub(super) use records::{decode, encode};

#[derive(Clone, Debug)]
pub(crate) struct Notification {
    pub client_id: String,
    pub principal: String,
    pub generation: u64,
    pub version: u64,
    pub kind: NotificationKind,
}

#[derive(Clone, Debug)]
pub(crate) enum NotificationKind {
    Durable,
    Live {
        boot: u64,
        instance: u64,
        message: mqtt_proto::Message,
        expiry: Option<Instant>,
    },
}

#[derive(Clone, Copy)]
pub(crate) struct NotificationLimits {
    pub max_entries: usize,
    pub max_bytes: usize,
    pub drop_old: bool,
}

pub(super) fn durable_key(client_id: &str, generation: u64) -> String {
    format!("d:{}:{}:{generation:020}", client_id.len(), client_id)
}

impl Notification {
    pub(super) fn key(&self) -> String {
        match self.kind {
            NotificationKind::Durable => durable_key(&self.client_id, self.generation),
            NotificationKind::Live { .. } => format!("l:{:020}", self.version),
        }
    }
}

impl RedbStore {
    pub(crate) fn discard_notification(
        &self,
        key: &str,
        generation: u64,
        version: u64,
    ) -> StoreResult<bool> {
        let transaction = self.db.begin_write().map_err(store_error)?;
        let value = transaction
            .open_table(NOTIFICATIONS)
            .map_err(store_error)?
            .get(key.to_owned())
            .map_err(store_error)?
            .map(|v| v.value());
        let Some(value) = value else {
            return Ok(false);
        };
        let value = decode(&value).ok_or_else(corrupt)?;
        if value.generation != generation || value.version != version {
            return Ok(false);
        }
        admission::remove(&transaction, key)?;
        transaction.commit().map_err(store_error)?;
        Ok(true)
    }
    #[cfg(test)]
    pub(crate) fn put_notification(
        &self,
        value: &Notification,
        limits: NotificationLimits,
    ) -> StoreResult<bool> {
        let transaction = self.db.begin_write().map_err(store_error)?;
        if !admission::put(&transaction, value, limits)? {
            return Ok(false);
        }
        transaction.commit().map_err(store_error)?;
        Ok(true)
    }

    pub(crate) fn notification_batch(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> StoreResult<Vec<(String, Notification)>> {
        use std::ops::Bound::{Excluded, Unbounded};
        let read = self.db.begin_read().map_err(store_error)?;
        let table = read.open_table(NOTIFICATIONS).map_err(store_error)?;
        let range = (
            after.map_or(Unbounded, |key| Excluded(key.to_owned())),
            Unbounded,
        );
        table
            .range(range)
            .map_err(store_error)?
            .take(limit.min(128))
            .map(|row| {
                let (key, value) = row.map_err(store_error)?;
                Ok((key.value(), decode(&value.value()).ok_or_else(corrupt)?))
            })
            .collect()
    }

    pub(crate) fn ack_notification(
        &self,
        key: &str,
        generation: u64,
        version: u64,
    ) -> StoreResult<bool> {
        let transaction = self.db.begin_write().map_err(store_error)?;
        let value = transaction
            .open_table(NOTIFICATIONS)
            .map_err(store_error)?
            .get(key.to_owned())
            .map_err(store_error)?
            .map(|v| v.value());
        let Some(value) = value else {
            return Ok(false);
        };
        let value = decode(&value).ok_or_else(corrupt)?;
        if value.generation != generation || value.version != version {
            return Ok(false);
        }
        if matches!(value.kind, NotificationKind::Durable) {
            let queue = transaction
                .open_table(OFFLINE)
                .map_err(store_error)?
                .get(value.client_id.clone())
                .map_err(store_error)?
                .map(|v| v.value());
            if queue
                .map(|v| offline::decode(&v).ok_or_else(corrupt))
                .transpose()?
                .is_some_and(|q| !q.is_empty())
            {
                return Ok(false);
            }
        }
        admission::remove(&transaction, key)?;
        transaction.commit().map_err(store_error)?;
        Ok(true)
    }

    pub(crate) fn claim_live(&self, key: &str) -> StoreResult<Option<Notification>> {
        let transaction = self.db.begin_write().map_err(store_error)?;
        let value = transaction
            .open_table(NOTIFICATIONS)
            .map_err(store_error)?
            .get(key.to_owned())
            .map_err(store_error)?
            .map(|v| v.value());
        let Some(value) = value else {
            return Ok(None);
        };
        let value = decode(&value).ok_or_else(corrupt)?;
        if matches!(value.kind, NotificationKind::Durable) {
            return Err(corrupt());
        }
        admission::remove(&transaction, key)?;
        transaction.commit().map_err(store_error)?;
        Ok(Some(value))
    }
}
