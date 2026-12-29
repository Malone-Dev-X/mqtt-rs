//! Incremental charged-entry and byte accounting for the retained table.

use redb::ReadableTable;

use super::*;

const USAGE_KEY: &str = "retained_usage";

fn decode(bytes: &[u8]) -> Option<(usize, usize)> {
    if bytes.len() != 16 {
        return None;
    }
    let entries = u64::from_le_bytes(bytes[..8].try_into().ok()?);
    let bytes = u64::from_le_bytes(bytes[8..].try_into().ok()?);
    Some((usize::try_from(entries).ok()?, usize::try_from(bytes).ok()?))
}

/// Read cached usage from a read transaction; a missing table or key means legacy/uninitialized.
pub(super) fn read(tx: &redb::ReadTransaction) -> StoreResult<Option<(usize, usize)>> {
    let table = match tx.open_table(METADATA) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(store_error(error)),
    };
    let raw = table
        .get(USAGE_KEY.to_owned())
        .map_err(store_error)?
        .map(|value| value.value());
    raw.map(|bytes| decode(&bytes).ok_or_else(corrupt))
        .transpose()
}

/// Read cached usage, or scan the retained table once when the cache is absent.
pub(super) fn read_or_scan(tx: &redb::ReadTransaction) -> StoreResult<(usize, usize)> {
    if let Some(usage) = read(tx)? {
        return Ok(usage);
    }
    let table = match tx.open_table(RETAINED) {
        Ok(table) => Some(table),
        Err(redb::TableError::TableDoesNotExist(_)) => None,
        Err(error) => return Err(store_error(error)),
    };
    match table {
        Some(table) => scan(&table),
        None => Ok((0, 0)),
    }
}

/// Read cached usage in a write transaction, initializing it by scanning legacy data if absent.
pub(super) fn load_or_initialize(tx: &redb::WriteTransaction) -> StoreResult<(usize, usize)> {
    {
        let table = tx.open_table(METADATA).map_err(store_error)?;
        let raw = table
            .get(USAGE_KEY.to_owned())
            .map_err(store_error)?
            .map(|value| value.value());
        if let Some(bytes) = raw {
            return decode(&bytes).ok_or_else(corrupt);
        }
    }
    let usage = {
        let table = tx.open_table(RETAINED).map_err(store_error)?;
        scan(&table)?
    };
    write_usage(tx, usage.0, usage.1)?;
    Ok(usage)
}

/// Persist charged entry and byte totals into the metadata table.
pub(super) fn write_usage(
    tx: &redb::WriteTransaction,
    entries: usize,
    bytes: usize,
) -> StoreResult<()> {
    let entries = u64::try_from(entries).map_err(|_| corrupt())?;
    let bytes = u64::try_from(bytes).map_err(|_| corrupt())?;
    let mut value = entries.to_le_bytes().to_vec();
    value.extend_from_slice(&bytes.to_le_bytes());
    tx.open_table(METADATA)
        .map_err(store_error)?
        .insert(USAGE_KEY.to_owned(), value)
        .map_err(store_error)?;
    Ok(())
}

/// Initialize usage during database open when the cache is absent and retained data is valid.
pub(super) fn initialize_open(tx: &redb::WriteTransaction) -> StoreResult<()> {
    let present = {
        let table = tx.open_table(METADATA).map_err(store_error)?;
        table
            .get(USAGE_KEY.to_owned())
            .map_err(store_error)?
            .is_some()
    };
    if present {
        return Ok(());
    }
    let usage = {
        let table = tx.open_table(RETAINED).map_err(store_error)?;
        match scan(&table) {
            Ok(usage) => usage,
            Err(BrokerError::Store(BrokerStoreError::CorruptRecord))
            | Err(BrokerError::RetainedQuota) => return Ok(()),
            Err(error) => return Err(error),
        }
    };
    write_usage(tx, usage.0, usage.1)
}

/// Drop cached usage after an internal raw table write so the next quota read rescans.
pub(super) fn invalidate(tx: &redb::WriteTransaction) -> StoreResult<()> {
    let mut table = tx.open_table(METADATA).map_err(store_error)?;
    if table
        .get(USAGE_KEY.to_owned())
        .map_err(store_error)?
        .is_some()
    {
        table.remove(USAGE_KEY.to_owned()).map_err(store_error)?;
    }
    Ok(())
}

fn scan<R>(table: &R) -> StoreResult<(usize, usize)>
where
    R: redb::ReadableTable<String, Vec<u8>> + ?Sized,
{
    let mut entries = 0usize;
    let mut bytes = 0usize;
    for entry in table.iter().map_err(store_error)? {
        let (_, value) = entry.map_err(store_error)?;
        let message = decode_retained(&value.value()).ok_or_else(corrupt)?;
        entries = entries.checked_add(1).ok_or_else(corrupt)?;
        bytes = bytes
            .checked_add(message.charged_bytes())
            .ok_or(BrokerError::RetainedQuota)?;
    }
    Ok((entries, bytes))
}
