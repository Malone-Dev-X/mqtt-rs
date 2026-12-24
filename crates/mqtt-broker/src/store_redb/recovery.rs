use super::*;
use crate::deliver::RoutedPublish;
use crate::store::StoredWill;
use std::time::Instant;

pub(super) fn enqueue(
    transaction: &redb::WriteTransaction,
    deliveries: &[RoutedPublish],
    expiry_at: Option<Instant>,
    limits: OfflineLimits,
) -> StoreResult<usize> {
    let mut accepted = 0;
    for delivery in deliveries {
        let changed = RedbMessageStore::edit_queue(transaction, &delivery.client_id, |queue| {
            Ok(queue.push(&delivery.msg, expiry_at, limits))
        })?;
        accepted += usize::from(changed);
    }
    Ok(accepted)
}

impl RedbStore {
    pub(crate) fn cancel_will(&self, record: &StoredWill) -> StoreResult<()> {
        let transaction = self.db.begin_write().map_err(store_error)?;
        if Self::take_will(&transaction, record)? {
            transaction.commit().map_err(store_error)?;
        }
        Ok(())
    }

    fn take_will(transaction: &redb::WriteTransaction, record: &StoredWill) -> StoreResult<bool> {
        let mut wills = transaction.open_table(WILLS).map_err(store_error)?;
        let key = record.identity.client_id.clone();
        let current = wills
            .get(key.clone())
            .map_err(store_error)?
            .map(|v| decode_will(key.clone(), &v.value()).ok_or_else(corrupt))
            .transpose()?;
        if current.is_none_or(|will| will.id != record.id) {
            return Ok(false);
        }
        wills.remove(key).map_err(store_error)?;
        Ok(true)
    }

    /// The startup barrier prevents a new connection replacing this client's Will.
    #[cfg(test)]
    pub(crate) fn recover_will(
        &self,
        record: &StoredWill,
        deliveries: &[RoutedPublish],
        expiry_at: Option<Instant>,
        limits: OfflineLimits,
    ) -> StoreResult<usize> {
        let transaction = self.db.begin_write().map_err(store_error)?;
        let accepted = Self::stage_will(&transaction, record, deliveries, expiry_at, limits)?;
        transaction.commit().map_err(store_error)?;
        Ok(accepted)
    }

    pub(super) fn stage_will(
        transaction: &redb::WriteTransaction,
        record: &StoredWill,
        deliveries: &[RoutedPublish],
        expiry_at: Option<Instant>,
        limits: OfflineLimits,
    ) -> StoreResult<usize> {
        if !Self::take_will(transaction, record)? {
            return Ok(0);
        }
        if record.message.retain {
            let mut table = transaction.open_table(RETAINED).map_err(store_error)?;
            let key = record.message.topic.as_str().to_owned();
            match RetainedMessage::from_delivery(&record.message, expiry_at) {
                Some(value) => {
                    table
                        .insert(key, encode_retained(&value))
                        .map_err(store_error)?;
                }
                None => {
                    table.remove(key).map_err(store_error)?;
                }
            }
        }
        enqueue(transaction, deliveries, expiry_at, limits)
    }
}
