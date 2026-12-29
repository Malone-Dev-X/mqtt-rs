use super::*;
use crate::store::replacement_fits;

/// Whether a retained replacement fits the configured budgets in `transaction`.
pub(in crate::store_redb) fn fits_in(
    transaction: &redb::WriteTransaction,
    limits: RetainedLimits,
    topic: &TopicName,
    new: Option<&RetainedMessage>,
) -> StoreResult<bool> {
    let Some(new) = new else {
        return Ok(true);
    };
    let (entries, bytes) = usage::load_or_initialize(transaction)?;
    let old = load_in(transaction, topic.as_str())?;
    validate_old(old.as_ref(), entries, bytes)?;
    Ok(replacement_fits(
        limits,
        entries,
        bytes,
        old.as_ref(),
        Some(new),
    ))
}

/// Apply one retained replacement or deletion against `transaction` with budget enforcement.
pub(in crate::store_redb) fn set_in(
    transaction: &redb::WriteTransaction,
    limits: RetainedLimits,
    topic: &TopicName,
    message: Option<&RetainedMessage>,
) -> StoreResult<()> {
    if !fits_in(transaction, limits, topic, message)? {
        return Err(BrokerError::RetainedQuota);
    }
    write_in(transaction, topic, message)
}

/// Write an already budget-checked retained replacement or deletion in `transaction`.
pub(in crate::store_redb) fn write_in(
    transaction: &redb::WriteTransaction,
    topic: &TopicName,
    message: Option<&RetainedMessage>,
) -> StoreResult<()> {
    write_key_in(transaction, topic.as_str(), message)
}

/// Remove a retained entry by raw table key, updating cached usage when present.
pub(in crate::store_redb) fn remove_key_in(
    transaction: &redb::WriteTransaction,
    key: &str,
) -> StoreResult<()> {
    write_key_in(transaction, key, None)
}

/// Initialize retained usage metadata during database open when absent and data is valid.
pub(in crate::store_redb) fn initialize_usage(
    transaction: &redb::WriteTransaction,
) -> StoreResult<()> {
    usage::initialize_open(transaction)
}

/// Invalidate cached retained usage after an internal raw retained-table write.
pub(in crate::store_redb) fn invalidate_usage(
    transaction: &redb::WriteTransaction,
) -> StoreResult<()> {
    usage::invalidate(transaction)
}

pub(super) fn validate_old(
    old: Option<&RetainedMessage>,
    entries: usize,
    bytes: usize,
) -> StoreResult<()> {
    if let Some(old) = old
        && (entries == 0 || bytes < old.charged_bytes())
    {
        return Err(corrupt());
    }
    Ok(())
}

fn load_in(
    transaction: &redb::WriteTransaction,
    key: &str,
) -> StoreResult<Option<RetainedMessage>> {
    let table = transaction.open_table(RETAINED).map_err(store_error)?;
    table
        .get(key.to_owned())
        .map_err(store_error)?
        .map(|value| decode_retained(value.value()).ok_or_else(corrupt))
        .transpose()
}

fn write_key_in(
    transaction: &redb::WriteTransaction,
    key: &str,
    message: Option<&RetainedMessage>,
) -> StoreResult<()> {
    let old = load_in(transaction, key)?;
    if old.is_none() && message.is_none() {
        return Ok(());
    }
    let (entries, bytes) = usage::load_or_initialize(transaction)?;
    let old_bytes = old.as_ref().map_or(0, RetainedMessage::charged_bytes);
    let new_bytes = message.map_or(0, RetainedMessage::charged_bytes);
    let next_entries = entries
        .checked_sub(usize::from(old.is_some()))
        .ok_or_else(corrupt)?
        .checked_add(usize::from(message.is_some()))
        .ok_or_else(corrupt)?;
    let next_bytes = bytes
        .checked_sub(old_bytes)
        .ok_or_else(corrupt)?
        .checked_add(new_bytes)
        .ok_or_else(corrupt)?;
    {
        let mut table = transaction.open_table(RETAINED).map_err(store_error)?;
        match message {
            Some(message) => {
                let value = encode_retained(message);
                table
                    .insert(key.to_owned(), value.as_slice())
                    .map_err(store_error)?;
            }
            None => {
                let _ = table.remove(key.to_owned()).map_err(store_error)?;
            }
        }
    }
    usage::write_usage(transaction, next_entries, next_bytes)
}
