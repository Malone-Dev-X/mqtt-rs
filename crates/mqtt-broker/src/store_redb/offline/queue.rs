use super::super::*;
use super::format::{self, QueueMeta, StoredQueue};
use redb::ReadableTable;

pub(super) fn entry_key(client_id: &str, sequence: u64) -> String {
    format!("{}{sequence:020}", prefix_client(client_id))
}

pub(super) fn read_queue(
    transaction: &redb::WriteTransaction,
    client_id: &str,
) -> StoreResult<Option<StoredQueue>> {
    let table = transaction.open_table(OFFLINE).map_err(store_error)?;
    let Some(value) = table.get(client_id.to_owned()).map_err(store_error)? else {
        return Ok(None);
    };
    parse_stored(value.value()).map(Some)
}

pub(super) fn parse_stored(raw: &[u8]) -> StoreResult<StoredQueue> {
    format::parse_queue(raw).ok_or_else(corrupt)
}

pub(super) fn write_meta(
    transaction: &redb::WriteTransaction,
    client_id: &str,
    meta: QueueMeta,
) -> StoreResult<()> {
    let value = format::encode_meta(&meta).ok_or_else(corrupt)?;
    transaction
        .open_table(OFFLINE)
        .map_err(store_error)?
        .insert(client_id.to_owned(), value.as_slice())
        .map_err(store_error)?;
    Ok(())
}

pub(super) fn write_full(
    transaction: &redb::WriteTransaction,
    client_id: &str,
    queue: &OfflineQueue,
) -> StoreResult<()> {
    if queue.is_empty() {
        remove_queue(transaction, client_id)?;
        notifications::admission::clear_wakeup(transaction, client_id)?;
        return Ok(());
    }
    remove_entries(transaction, client_id)?;
    {
        let mut table = transaction
            .open_table(OFFLINE_ENTRIES)
            .map_err(store_error)?;
        for entry in queue.iter() {
            let value = format::encode_entry(entry);
            table
                .insert(entry_key(client_id, entry.sequence), value.as_slice())
                .map_err(store_error)?;
        }
    }
    write_meta(
        transaction,
        client_id,
        QueueMeta {
            next_sequence: queue.next_sequence(),
            entries: queue.len(),
            bytes: queue.bytes(),
        },
    )
}

/// Remove every per-entry queue row for a client.
pub(in crate::store_redb) fn remove_entries(
    transaction: &redb::WriteTransaction,
    client_id: &str,
) -> StoreResult<()> {
    let prefix = prefix_client(client_id);
    let mut table = transaction
        .open_table(OFFLINE_ENTRIES)
        .map_err(store_error)?;
    let keys = table
        .range(prefix.clone()..)
        .map_err(store_error)?
        .map(|row| row.map(|(key, _)| key.value()).map_err(store_error))
        .take_while(|key| {
            key.as_ref().is_err() || key.as_ref().is_ok_and(|key| key.starts_with(&prefix))
        })
        .collect::<StoreResult<Vec<_>>>()?;
    for key in keys {
        table.remove(key).map_err(store_error)?;
    }
    Ok(())
}

/// Remove an offline queue and all its entries.
pub(in crate::store_redb) fn remove_queue(
    transaction: &redb::WriteTransaction,
    client_id: &str,
) -> StoreResult<()> {
    remove_entries(transaction, client_id)?;
    transaction
        .open_table(OFFLINE)
        .map_err(store_error)?
        .remove(client_id.to_owned())
        .map_err(store_error)?;
    Ok(())
}

/// Return up to `limit` front offline entries from a read snapshot.
pub(in crate::store_redb) fn next_batch(
    read: &redb::ReadTransaction,
    client_id: &str,
    limit: usize,
) -> StoreResult<Vec<StoredOffline>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let stored = {
        let table = match read.open_table(OFFLINE) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(error) => return Err(store_error(error)),
        };
        match table.get(client_id.to_owned()).map_err(store_error)? {
            Some(value) => Some(parse_stored(value.value())?),
            None => None,
        }
    };
    let Some(stored) = stored else {
        return Ok(Vec::new());
    };
    match stored {
        StoredQueue::Legacy(queue) => Ok(queue.iter().take(limit).cloned().collect()),
        StoredQueue::Meta(meta) => {
            if meta.entries == 0 {
                return Err(corrupt());
            }
            let prefix = prefix_client(client_id);
            let table = match read.open_table(OFFLINE_ENTRIES) {
                Ok(table) => table,
                Err(redb::TableError::TableDoesNotExist(_)) => return Err(corrupt()),
                Err(error) => return Err(store_error(error)),
            };
            let mut rows = table.range(prefix.clone()..).map_err(store_error)?;
            let mut entries = Vec::with_capacity(limit.min(meta.entries));
            for _ in 0..limit {
                let Some(row) = rows.next() else {
                    break;
                };
                let (key, value) = row.map_err(store_error)?;
                if !key.value().starts_with(&prefix) {
                    break;
                }
                let raw = value.value();
                let entry = format::decode_entry(raw).ok_or_else(corrupt)?;
                if entry.sequence >= meta.next_sequence {
                    return Err(corrupt());
                }
                entries.push(entry);
            }
            if entries.is_empty() {
                return Err(corrupt());
            }
            Ok(entries)
        }
    }
}

/// Return the front offline entry from a read snapshot.
pub(in crate::store_redb) fn next(
    read: &redb::ReadTransaction,
    client_id: &str,
) -> StoreResult<Option<StoredOffline>> {
    Ok(next_batch(read, client_id, 1)?.into_iter().next())
}

/// Whether a stored queue value contains at least one entry.
pub(in crate::store_redb) fn non_empty(raw: &[u8]) -> StoreResult<bool> {
    Ok(match parse_stored(raw)? {
        StoredQueue::Legacy(queue) => !queue.is_empty(),
        StoredQueue::Meta(meta) => meta.entries > 0,
    })
}
