use super::*;
use crate::store::replacement_fits;
use redb::ReadableTable;

#[cfg(test)]
mod tests;

impl RetainedStore for RedbRetainedStore {
    fn can_set(&self, topic: &TopicName, message: &RetainedMessage) -> StoreResult<bool> {
        let transaction = self.store.db.begin_read().map_err(store_error)?;
        let table = transaction.open_table(RETAINED).map_err(store_error)?;
        let mut entries = 0usize;
        let mut bytes = 0usize;
        let old = table
            .get(topic.as_str().to_owned())
            .map_err(store_error)?
            .map(|value| decode_retained(&value.value()).ok_or_else(corrupt))
            .transpose()?;
        for entry in table.iter().map_err(store_error)? {
            let (_, value) = entry.map_err(store_error)?;
            let current = decode_retained(&value.value()).ok_or_else(corrupt)?;
            entries += 1;
            bytes = bytes
                .checked_add(current.charged_bytes())
                .ok_or(BrokerError::RetainedQuota)?;
        }
        Ok(replacement_fits(
            self.limits,
            entries,
            bytes,
            old.as_ref(),
            Some(message),
        ))
    }

    fn set(&self, topic: &TopicName, message: Option<RetainedMessage>) -> StoreResult<()> {
        let transaction = self.store.begin_write()?;
        set_in(&transaction, self.limits, topic, message.as_ref())?;
        self.store.commit_write(transaction)
    }
    fn get(&self, topic: &TopicName) -> StoreResult<Option<RetainedMessage>> {
        self.store
            .read(RETAINED, topic.as_str().to_owned())?
            .map(|bytes| decode_retained(&bytes).ok_or_else(corrupt))
            .transpose()
    }
    fn matching(&self, filter: &mqtt_proto::TopicFilter) -> StoreResult<Vec<RetainedMessage>> {
        let mut messages = Vec::new();
        for (_, bytes) in self.store.scan(RETAINED, None)? {
            let message = decode_retained(&bytes).ok_or_else(corrupt)?;
            if filter.matches(&message.topic) {
                messages.push(message);
            }
        }
        Ok(messages)
    }
    fn list(&self) -> StoreResult<Vec<RetainedMessage>> {
        let mut messages = Vec::new();
        for (_, bytes) in self.store.scan(RETAINED, None)? {
            messages.push(decode_retained(&bytes).ok_or_else(corrupt)?);
        }
        Ok(messages)
    }
    fn purge_expired_retained(&self, now: std::time::Instant) -> StoreResult<usize> {
        let mut count = 0;
        for (key, bytes) in self.store.scan(RETAINED, None)? {
            let message = decode_retained(&bytes).ok_or_else(corrupt)?;
            if message.expiry_at.is_some_and(|at| at <= now) {
                #[cfg(test)]
                tests::before_delete();
                let transaction = self.store.begin_write()?;
                let removed = {
                    let mut table = transaction.open_table(RETAINED).map_err(store_error)?;
                    // Replacements serialize with this read and delete in the same transaction.
                    let current = table
                        .get(key.clone())
                        .map_err(store_error)?
                        .map(|value| decode_retained(&value.value()).ok_or_else(corrupt))
                        .transpose()?;
                    if current.is_some_and(|message| message.expiry_at.is_some_and(|at| at <= now))
                    {
                        let _ = table.remove(key).map_err(store_error)?;
                        true
                    } else {
                        false
                    }
                };
                self.store.commit_write(transaction)?;
                count += usize::from(removed);
            }
        }
        Ok(count)
    }
}

/// Whether a retained replacement or deletion fits the configured budgets in `transaction`.
pub(super) fn fits_in(
    transaction: &redb::WriteTransaction,
    limits: RetainedLimits,
    topic: &TopicName,
    new: Option<&RetainedMessage>,
) -> StoreResult<bool> {
    let Some(new) = new else {
        return Ok(true);
    };
    let table = transaction.open_table(RETAINED).map_err(store_error)?;
    let old = table
        .get(topic.as_str().to_owned())
        .map_err(store_error)?
        .map(|value| decode_retained(&value.value()).ok_or_else(corrupt))
        .transpose()?;
    let mut entries = 0usize;
    let mut bytes = 0usize;
    for entry in table.iter().map_err(store_error)? {
        let (_, value) = entry.map_err(store_error)?;
        let current = decode_retained(&value.value()).ok_or_else(corrupt)?;
        entries += 1;
        bytes = bytes
            .checked_add(current.charged_bytes())
            .ok_or(BrokerError::RetainedQuota)?;
    }
    Ok(replacement_fits(
        limits,
        entries,
        bytes,
        old.as_ref(),
        Some(new),
    ))
}

/// Apply one retained replacement or deletion against `transaction` with budget enforcement.
pub(super) fn set_in(
    transaction: &redb::WriteTransaction,
    limits: RetainedLimits,
    topic: &TopicName,
    message: Option<&RetainedMessage>,
) -> StoreResult<()> {
    let fits = {
        let table = transaction.open_table(RETAINED).map_err(store_error)?;
        let existing = table
            .get(topic.as_str().to_owned())
            .map_err(store_error)?
            .map(|value| decode_retained(&value.value()).ok_or_else(corrupt))
            .transpose()?;
        let quota_disabled = limits.max_entries == 0 && limits.max_bytes == 0;
        if existing.is_some() && quota_disabled {
            true
        } else {
            let mut entries = 0usize;
            let mut bytes = 0usize;
            for entry in table.iter().map_err(store_error)? {
                let (_, value) = entry.map_err(store_error)?;
                let current = decode_retained(&value.value()).ok_or_else(corrupt)?;
                entries += 1;
                bytes = bytes
                    .checked_add(current.charged_bytes())
                    .ok_or(BrokerError::RetainedQuota)?;
            }
            replacement_fits(limits, entries, bytes, existing.as_ref(), message)
        }
    };
    if !fits {
        return Err(BrokerError::RetainedQuota);
    }
    write_in(transaction, topic, message)
}

/// Write an already budget-checked retained replacement or deletion in `transaction`.
pub(super) fn write_in(
    transaction: &redb::WriteTransaction,
    topic: &TopicName,
    message: Option<&RetainedMessage>,
) -> StoreResult<()> {
    let mut table = transaction.open_table(RETAINED).map_err(store_error)?;
    match message {
        Some(message) => {
            table
                .insert(topic.as_str().to_owned(), encode_retained(message))
                .map_err(store_error)?;
        }
        None => {
            let _ = table
                .remove(topic.as_str().to_owned())
                .map_err(store_error)?;
        }
    }
    Ok(())
}
