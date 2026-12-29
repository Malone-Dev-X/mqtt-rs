use super::super::*;
use super::format::{self, QueueMeta, StoredQueue};
use super::queue::{parse_stored, read_raw, remove_queue, write_full, write_meta};
use mqtt_session::StoredOutbound;
use std::time::Instant;

/// Remove the front entry matching `sequence`, optionally staging its outbound exchange.
pub(in crate::store_redb) fn promote(
    transaction: &redb::WriteTransaction,
    client_id: &str,
    sequence: u64,
    outbound_state: Option<&StoredOutbound>,
) -> StoreResult<bool> {
    let raw = read_raw(transaction, client_id)?;
    let Some(raw) = raw else {
        return Ok(false);
    };
    match parse_stored(&raw)? {
        StoredQueue::Legacy(mut queue) => {
            if queue.front().is_none_or(|entry| entry.sequence != sequence) {
                return Ok(false);
            }
            queue.pop_front();
            if queue.is_empty() {
                remove_queue(transaction, client_id)?;
                notifications::admission::clear_wakeup(transaction, client_id)?;
            } else {
                write_full(transaction, client_id, &queue)?;
            }
        }
        StoredQueue::Meta(meta) => {
            let remaining = remove_front(transaction, client_id, meta, sequence)?;
            let Some((remaining_entries, remaining_bytes)) = remaining else {
                return Ok(false);
            };
            if remaining_entries == 0 {
                transaction
                    .open_table(OFFLINE)
                    .map_err(store_error)?
                    .remove(client_id.to_owned())
                    .map_err(store_error)?;
                notifications::admission::clear_wakeup(transaction, client_id)?;
            } else {
                write_meta(
                    transaction,
                    client_id,
                    QueueMeta {
                        next_sequence: meta.next_sequence,
                        entries: remaining_entries,
                        bytes: remaining_bytes,
                    },
                )?;
            }
        }
    }
    if let Some(state) = outbound_state {
        let pid = state.publish.packet_id.ok_or_else(corrupt)?;
        transaction
            .open_table(OUTBOUND)
            .map_err(store_error)?
            .insert(key_client_pid(client_id, pid.0), outbound::encode(state))
            .map_err(store_error)?;
    }
    Ok(true)
}

fn remove_front(
    transaction: &redb::WriteTransaction,
    client_id: &str,
    meta: QueueMeta,
    sequence: u64,
) -> StoreResult<Option<(usize, usize)>> {
    if meta.entries == 0 {
        return Err(corrupt());
    }
    let prefix = prefix_client(client_id);
    let (key, raw_entry) = {
        let table = transaction
            .open_table(OFFLINE_ENTRIES)
            .map_err(store_error)?;
        let mut rows = table.range(prefix.clone()..).map_err(store_error)?;
        let Some(row) = rows.next() else {
            return Err(corrupt());
        };
        let (key, value) = row.map_err(store_error)?;
        let key = key.value();
        if !key.starts_with(&prefix) {
            return Err(corrupt());
        }
        (key, value.value())
    };
    let entry = format::decode_entry(&raw_entry).ok_or_else(corrupt)?;
    if entry.sequence != sequence {
        return Ok(None);
    }
    let entry_bytes = crate::store::offline_data_bytes(&entry.message);
    let remaining_entries = meta.entries.checked_sub(1).ok_or_else(corrupt)?;
    let remaining_bytes = meta.bytes.checked_sub(entry_bytes).ok_or_else(corrupt)?;
    {
        let mut table = transaction
            .open_table(OFFLINE_ENTRIES)
            .map_err(store_error)?;
        table.remove(key).map_err(store_error)?;
    }
    Ok(Some((remaining_entries, remaining_bytes)))
}

/// Remove expired entries from one client queue and return how many were removed.
pub(in crate::store_redb) fn purge_expired(
    transaction: &redb::WriteTransaction,
    client_id: &str,
    now: Instant,
) -> StoreResult<usize> {
    let raw = read_raw(transaction, client_id)?;
    let Some(raw) = raw else {
        return Ok(0);
    };
    match parse_stored(&raw)? {
        StoredQueue::Legacy(mut queue) => {
            let before = queue.len();
            queue.retain(|entry| entry.expiry_at.is_none_or(|at| at > now));
            let removed = before - queue.len();
            if removed == 0 {
                return Ok(0);
            }
            if queue.is_empty() {
                remove_queue(transaction, client_id)?;
                notifications::admission::clear_wakeup(transaction, client_id)?;
            } else {
                write_full(transaction, client_id, &queue)?;
            }
            Ok(removed)
        }
        StoredQueue::Meta(meta) => {
            if meta.entries == 0 {
                return Err(corrupt());
            }
            let prefix = prefix_client(client_id);
            let mut table = transaction
                .open_table(OFFLINE_ENTRIES)
                .map_err(store_error)?;
            let mut keys = Vec::new();
            let mut removed = 0usize;
            let mut removed_bytes = 0usize;
            let mut entries_seen = 0usize;
            let mut bytes_seen = 0usize;
            for row in table.range(prefix.clone()..).map_err(store_error)? {
                let (key, value) = row.map_err(store_error)?;
                let key = key.value();
                if !key.starts_with(&prefix) {
                    break;
                }
                let raw = value.value();
                let entry = format::decode_entry(&raw).ok_or_else(corrupt)?;
                let entry_bytes = crate::store::offline_data_bytes(&entry.message);
                entries_seen = entries_seen.checked_add(1).ok_or_else(corrupt)?;
                bytes_seen = bytes_seen.checked_add(entry_bytes).ok_or_else(corrupt)?;
                if entry.expiry_at.is_some_and(|at| at <= now) {
                    removed += 1;
                    removed_bytes = removed_bytes.checked_add(entry_bytes).ok_or_else(corrupt)?;
                    keys.push(key);
                }
            }
            if entries_seen != meta.entries || bytes_seen != meta.bytes {
                return Err(corrupt());
            }
            if removed == 0 {
                return Ok(0);
            }
            for key in keys {
                table.remove(key).map_err(store_error)?;
            }
            drop(table);
            let remaining_entries = meta.entries.checked_sub(removed).ok_or_else(corrupt)?;
            let remaining_bytes = meta.bytes.checked_sub(removed_bytes).ok_or_else(corrupt)?;
            if remaining_entries == 0 {
                remove_queue(transaction, client_id)?;
                notifications::admission::clear_wakeup(transaction, client_id)?;
            } else {
                write_meta(
                    transaction,
                    client_id,
                    QueueMeta {
                        next_sequence: meta.next_sequence,
                        entries: remaining_entries,
                        bytes: remaining_bytes,
                    },
                )?;
            }
            Ok(removed)
        }
    }
}
