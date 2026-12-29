use super::*;
use crate::store::replacement_fits;
use redb::ReadableTable;

mod usage;
mod write;
pub(super) use write::{fits_in, initialize_usage, invalidate_usage, write_in};
use write::{remove_key_in, set_in, validate_old};

#[cfg(test)]
mod tests;

impl RetainedStore for RedbRetainedStore {
    fn can_set(&self, topic: &TopicName, message: &RetainedMessage) -> StoreResult<bool> {
        let transaction = self.store.db.begin_read().map_err(store_error)?;
        let (entries, bytes) = usage::read_or_scan(&transaction)?;
        let table = match transaction.open_table(RETAINED) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => {
                return Ok(replacement_fits(
                    self.limits,
                    0,
                    0,
                    None,
                    Some(message.charged_bytes()),
                ));
            }
            Err(error) => return Err(store_error(error)),
        };
        let old_bytes = table
            .get(topic.as_str().to_owned())
            .map_err(store_error)?
            .map(|value| {
                decode_retained_record(value.value())
                    .map(|record| record.charged_bytes())
                    .ok_or_else(corrupt)
            })
            .transpose()?;
        validate_old(old_bytes, entries, bytes)?;
        Ok(replacement_fits(
            self.limits,
            entries,
            bytes,
            old_bytes,
            Some(message.charged_bytes()),
        ))
    }

    fn set(&self, topic: &TopicName, message: Option<RetainedMessage>) -> StoreResult<()> {
        let transaction = self.store.begin_write()?;
        set_in(&transaction, self.limits, topic, message.as_ref())?;
        self.store.commit_write(transaction)
    }
    fn get(&self, topic: &TopicName) -> StoreResult<Option<RetainedMessage>> {
        self.store
            .read_with(RETAINED, topic.as_str().to_owned(), |value| {
                decode_retained(value).ok_or_else(corrupt)
            })
    }
    fn matching(&self, filter: &mqtt_proto::TopicFilter) -> StoreResult<Vec<RetainedMessage>> {
        let mut messages = Vec::new();
        self.store.scan_with(RETAINED, None, |_key, value| {
            let record = decode_retained_record(value).ok_or_else(corrupt)?;
            if filter.matches(record.topic()) {
                messages.push(record.into_message());
            }
            Ok(())
        })?;
        Ok(messages)
    }
    fn list(&self) -> StoreResult<Vec<RetainedMessage>> {
        self.store.scan_with(RETAINED, None, |_key, value| {
            decode_retained(value).ok_or_else(corrupt)
        })
    }
    fn purge_expired_retained(&self, now: std::time::Instant) -> StoreResult<usize> {
        let mut candidates = Vec::new();
        self.store.scan_with(RETAINED, None, |key, value| {
            let record = decode_retained_record(value).ok_or_else(corrupt)?;
            if record.expiry_at().is_some_and(|at| at <= now) {
                candidates.push(key);
            }
            Ok(())
        })?;
        let mut count = 0;
        for batch in candidates.chunks(EXPIRY_PURGE_BATCH) {
            #[cfg(test)]
            tests::before_delete();
            let transaction = self.store.begin_write()?;
            let mut removed = 0;
            for key in batch {
                let expired = {
                    let table = transaction.open_table(RETAINED).map_err(store_error)?;
                    // Replacements serialize with this read and delete in the same transaction.
                    table
                        .get(key.clone())
                        .map_err(store_error)?
                        .map(|value| {
                            decode_retained_record(value.value())
                                .map(|record| record.expiry_at())
                                .ok_or_else(corrupt)
                        })
                        .transpose()?
                        .is_some_and(|expiry| expiry.is_some_and(|at| at <= now))
                };
                if expired {
                    remove_key_in(&transaction, key)?;
                    removed += 1;
                }
            }
            if removed > 0 {
                self.store.commit_write(transaction)?;
                count += removed;
            }
        }
        Ok(count)
    }
}
