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
        let current = self.read_with(WILLS, record.identity.client_id.clone(), |bytes| {
            decode_will(record.identity.client_id.clone(), bytes).ok_or_else(corrupt)
        })?;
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
        let transaction = self.begin_write()?;
        let result = Self::stage_runtime_will(
            &transaction,
            record,
            targets,
            expiry,
            queue_limits,
            notification_limits,
        )?;
        if matches!(result, WillCommit::Committed(_)) {
            self.commit_write(transaction)?;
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
        let current = {
            let table = transaction.open_table(WILLS).map_err(store_error)?;
            match table
                .get(record.identity.client_id.clone())
                .map_err(store_error)?
            {
                Some(value) => Some(
                    decode_will(record.identity.client_id.clone(), value.value())
                        .ok_or_else(corrupt)?,
                ),
                None => None,
            }
        };
        let Some(current) = current else {
            return Ok(WillCommit::Missing);
        };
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
    let session = {
        let table = tx.open_table(SESSIONS).map_err(store_error)?;
        match table.get(n.client_id.clone()).map_err(store_error)? {
            Some(value) => Some(decode_session(value.value()).ok_or_else(corrupt)?),
            None => None,
        }
    };
    let Some(session) = session else {
        return Ok(Admission::Stale);
    };
    if session.generation != n.generation
        || session.principal.as_deref() != Some(&n.principal)
        || session.expiry_at.is_some_and(|at| at <= Instant::now())
    {
        return Ok(Admission::Stale);
    }
    let plan = offline::plan_push(tx, &n.client_id, &target.message, expiry, limits)?;
    let Some(plan) = plan else {
        return Ok(Admission::QueueFull);
    };
    // Mutate a local plan first: a rejected notification cannot evict queued data.
    n.version = RedbStore::next_generation(tx)?;
    if !notifications::admission::put(tx, &n, notification_limits)? {
        return Ok(Admission::OutboxFull);
    }
    offline::apply_push(tx, &n.client_id, plan)?;
    Ok(Admission::Accepted)
}
