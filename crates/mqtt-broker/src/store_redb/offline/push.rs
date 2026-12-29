use super::super::*;
use super::format::{self, QueueMeta, StoredQueue};
use super::queue::{entry_key, parse_stored, read_raw, write_full, write_meta};
use mqtt_proto::Message;
use std::time::Instant;

/// Planned queue insertion that can be deferred until related notifications are admitted.
pub(in crate::store_redb) struct PushPlan(PushKind);

enum PushKind {
    Full(OfflineQueue),
    Meta {
        meta: QueueMeta,
        evictions: Vec<String>,
        entry: StoredOffline,
    },
}

/// Validate and plan one offline enqueue without mutating the transaction.
pub(in crate::store_redb) fn plan_push(
    transaction: &redb::WriteTransaction,
    client_id: &str,
    message: &Message,
    expiry_at: Option<Instant>,
    limits: OfflineLimits,
) -> StoreResult<Option<PushPlan>> {
    let size = crate::store::offline_data_bytes(message);
    if limits.max_entries == 0 || size > limits.max_bytes {
        return Ok(None);
    }
    let Some(raw) = read_raw(transaction, client_id)? else {
        let mut queue = OfflineQueue::default();
        if !queue.push(message, expiry_at, limits) {
            return Ok(None);
        }
        return Ok(Some(PushPlan(PushKind::Full(queue))));
    };
    match parse_stored(&raw)? {
        StoredQueue::Legacy(mut queue) => {
            if !queue.push(message, expiry_at, limits) {
                return Ok(None);
            }
            Ok(Some(PushPlan(PushKind::Full(queue))))
        }
        StoredQueue::Meta(meta) => plan_meta(
            transaction,
            client_id,
            meta,
            message,
            expiry_at,
            limits,
            size,
        ),
    }
}

fn plan_meta(
    transaction: &redb::WriteTransaction,
    client_id: &str,
    meta: QueueMeta,
    message: &Message,
    expiry_at: Option<Instant>,
    limits: OfflineLimits,
    size: usize,
) -> StoreResult<Option<PushPlan>> {
    if meta.entries == 0 {
        return Err(corrupt());
    }
    let mut entries = meta.entries;
    let mut bytes = meta.bytes;
    let mut evictions = Vec::new();
    if entries >= limits.max_entries || bytes.saturating_add(size) > limits.max_bytes {
        if !limits.drop_old {
            return Ok(None);
        }
        let prefix = prefix_client(client_id);
        let table = transaction
            .open_table(OFFLINE_ENTRIES)
            .map_err(store_error)?;
        let mut rows = table.range(prefix.clone()..).map_err(store_error)?;
        while entries >= limits.max_entries || bytes.saturating_add(size) > limits.max_bytes {
            let Some(row) = rows.next() else {
                return Err(corrupt());
            };
            let (key, value) = row.map_err(store_error)?;
            let key = key.value();
            if !key.starts_with(&prefix) {
                return Err(corrupt());
            }
            let raw = value.value();
            let entry = format::decode_entry(&raw).ok_or_else(corrupt)?;
            entries = entries.checked_sub(1).ok_or_else(corrupt)?;
            bytes = bytes
                .checked_sub(crate::store::offline_data_bytes(&entry.message))
                .ok_or_else(corrupt)?;
            evictions.push(key);
        }
    }
    let Some(next_sequence) = meta.next_sequence.checked_add(1) else {
        return Ok(None);
    };
    let entries = entries.checked_add(1).ok_or_else(corrupt)?;
    let bytes = bytes.checked_add(size).ok_or_else(corrupt)?;
    Ok(Some(PushPlan(PushKind::Meta {
        meta: QueueMeta {
            next_sequence,
            entries,
            bytes,
        },
        evictions,
        entry: StoredOffline {
            sequence: meta.next_sequence,
            message: message.clone(),
            expiry_at,
        },
    })))
}

/// Apply a previously planned insertion to the same write transaction.
pub(in crate::store_redb) fn apply_push(
    transaction: &redb::WriteTransaction,
    client_id: &str,
    plan: PushPlan,
) -> StoreResult<()> {
    match plan.0 {
        PushKind::Full(queue) => write_full(transaction, client_id, &queue),
        PushKind::Meta {
            meta,
            evictions,
            entry,
        } => {
            {
                let mut table = transaction
                    .open_table(OFFLINE_ENTRIES)
                    .map_err(store_error)?;
                for key in evictions {
                    table.remove(key).map_err(store_error)?;
                }
                table
                    .insert(
                        entry_key(client_id, entry.sequence),
                        format::encode_entry(&entry),
                    )
                    .map_err(store_error)?;
            }
            write_meta(transaction, client_id, meta)
        }
    }
}

/// Enqueue one offline message if it fits the limits.
pub(in crate::store_redb) fn enqueue(
    transaction: &redb::WriteTransaction,
    client_id: &str,
    message: &Message,
    expiry_at: Option<Instant>,
    limits: OfflineLimits,
) -> StoreResult<bool> {
    match plan_push(transaction, client_id, message, expiry_at, limits)? {
        Some(plan) => {
            apply_push(transaction, client_id, plan)?;
            Ok(true)
        }
        None => Ok(false),
    }
}
