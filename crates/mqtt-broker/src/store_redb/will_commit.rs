//! One durable decision owns the Will, retained update, queues and wakeups.
use super::*;
use notifications::{Notification, NotificationKind, NotificationLimits};
use std::time::Instant;

#[derive(Clone)]
pub(crate) struct WillTarget {
    pub notification: Notification,
    pub message: mqtt_proto::Message,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Admission {
    Accepted,
    Stale,
    QueueFull,
    OutboxFull,
}

pub(crate) enum WillCommit {
    Committed(Vec<Admission>),
    Missing,
    Superseded,
}

impl RedbStore {
    pub(crate) fn has_will(&self, record: &crate::StoredWill) -> StoreResult<bool> {
        let current = self
            .read(WILLS, record.identity.client_id.clone())?
            .map(|bytes| decode_will(record.identity.client_id.clone(), &bytes).ok_or_else(corrupt))
            .transpose()?;
        match current {
            None => Ok(false),
            Some(will) if will.id == record.id => Ok(true),
            Some(_) => Err(BrokerError::Store("Will ownership changed".into())),
        }
    }
    pub(crate) fn commit_will(
        &self,
        record: &crate::StoredWill,
        targets: &[WillTarget],
        expiry: Option<Instant>,
        queue_limits: OfflineLimits,
        notification_limits: NotificationLimits,
    ) -> StoreResult<WillCommit> {
        let transaction = self.db.begin_write().map_err(store_error)?;
        let result = Self::stage_runtime_will(
            &transaction,
            record,
            targets,
            expiry,
            queue_limits,
            notification_limits,
        )?;
        if matches!(result, WillCommit::Committed(_)) {
            transaction.commit().map_err(store_error)?;
        }
        Ok(result)
    }

    pub(super) fn stage_runtime_will(
        transaction: &redb::WriteTransaction,
        record: &crate::StoredWill,
        targets: &[WillTarget],
        expiry: Option<Instant>,
        queue_limits: OfflineLimits,
        notification_limits: NotificationLimits,
    ) -> StoreResult<WillCommit> {
        let current = transaction
            .open_table(WILLS)
            .map_err(store_error)?
            .get(record.identity.client_id.clone())
            .map_err(store_error)?
            .map(|v| v.value());
        let Some(current) = current else {
            return Ok(WillCommit::Missing);
        };
        let current =
            decode_will(record.identity.client_id.clone(), &current).ok_or_else(corrupt)?;
        if current.id != record.id {
            return Ok(WillCommit::Superseded);
        }
        let mut accepted = Vec::with_capacity(targets.len());
        for target in targets {
            accepted.push(stage_target(
                transaction,
                target,
                expiry,
                queue_limits,
                notification_limits,
            )?);
        }
        // Reuse retained update and Will consumption without adding the queues twice.
        Self::stage_will(transaction, record, &[], expiry, queue_limits)?;
        Ok(WillCommit::Committed(accepted))
    }
}

fn stage_target(
    tx: &redb::WriteTransaction,
    target: &WillTarget,
    expiry: Option<Instant>,
    limits: OfflineLimits,
    notification_limits: NotificationLimits,
) -> StoreResult<Admission> {
    let mut n = target.notification.clone();
    if !matches!(n.kind, NotificationKind::Durable) {
        n.version = RedbStore::next_generation(tx)?;
        return Ok(
            if notifications::admission::put(tx, &n, notification_limits)? {
                Admission::Accepted
            } else {
                Admission::OutboxFull
            },
        );
    }
    let session = tx
        .open_table(SESSIONS)
        .map_err(store_error)?
        .get(n.client_id.clone())
        .map_err(store_error)?
        .map(|v| v.value());
    let Some(session) = session else {
        return Ok(Admission::Stale);
    };
    let session = decode_session(&session).ok_or_else(corrupt)?;
    if session.generation != n.generation
        || session.principal.as_deref() != Some(&n.principal)
        || session.expiry_at.is_some_and(|at| at <= Instant::now())
    {
        return Ok(Admission::Stale);
    }
    let raw = tx
        .open_table(OFFLINE)
        .map_err(store_error)?
        .get(n.client_id.clone())
        .map_err(store_error)?
        .map(|v| v.value());
    let mut queue = raw
        .map(|raw| offline::decode(&raw).ok_or_else(corrupt))
        .transpose()?
        .unwrap_or_default();
    // Mutate a local copy first: a rejected notification cannot evict queued data.
    if !queue.push(&target.message, expiry, limits) {
        return Ok(Admission::QueueFull);
    }
    n.version = RedbStore::next_generation(tx)?;
    if !notifications::admission::put(tx, &n, notification_limits)? {
        return Ok(Admission::OutboxFull);
    }
    tx.open_table(OFFLINE)
        .map_err(store_error)?
        .insert(n.client_id, offline::encode(&queue))
        .map_err(store_error)?;
    Ok(Admission::Accepted)
}
