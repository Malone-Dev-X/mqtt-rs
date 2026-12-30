use super::*;
use mqtt_session::StoredOutbound;

impl RedbStore {
    /// Delete selected outbound exchanges for one client in a single transaction.
    pub(crate) fn clear_outbound_batch(
        &self,
        client_id: &str,
        packet_ids: &[u16],
    ) -> StoreResult<()> {
        if packet_ids.is_empty() {
            return Ok(());
        }
        let transaction = self.begin_write()?;
        {
            let mut table = transaction.open_table(OUTBOUND).map_err(store_error)?;
            for &packet_id in packet_ids {
                let _ = table
                    .remove(key_client_pid(client_id, packet_id))
                    .map_err(store_error)?;
            }
        }
        self.commit_write(transaction)
    }

    /// Delete all inbound and outbound exchanges for one client in a single transaction.
    pub(crate) fn clear_exchanges(&self, client_id: &str) -> StoreResult<()> {
        let transaction = self.begin_write()?;
        let prefix = prefix_client(client_id);
        let mut removed = false;
        for definition in [INBOUND, OUTBOUND] {
            removed |= remove_prefix(&transaction, definition, &prefix)? > 0;
        }
        if removed {
            self.commit_write(transaction)?;
        }
        Ok(())
    }
}

impl MessageStore for RedbMessageStore {
    fn enqueue_recovered(
        &self,
        deliveries: &[crate::deliver::RoutedPublish],
        expiry_at: Option<std::time::Instant>,
        limits: OfflineLimits,
    ) -> StoreResult<usize> {
        let transaction = self.store.begin_write()?;
        let accepted = super::recovery::enqueue(&transaction, deliveries, expiry_at, limits)?;
        self.store.commit_write(transaction)?;
        Ok(accepted)
    }
    fn enqueue_offline(
        &self,
        client_id: &str,
        message: &mqtt_proto::Message,
        expiry_at: Option<std::time::Instant>,
        limits: OfflineLimits,
    ) -> StoreResult<bool> {
        let transaction = self.store.begin_write()?;
        let accepted = offline::enqueue(&transaction, client_id, message, expiry_at, limits)?;
        self.store.commit_write(transaction)?;
        Ok(accepted)
    }
    fn next_offline(&self, client_id: &str) -> StoreResult<Option<StoredOffline>> {
        let transaction = self.store.db.begin_read().map_err(store_error)?;
        offline::next(&transaction, client_id)
    }
    fn promote_offline(
        &self,
        client_id: &str,
        sequence: u64,
        state: Option<&StoredOutbound>,
    ) -> StoreResult<bool> {
        let transaction = self.store.begin_write()?;
        let changed = offline::promote(&transaction, client_id, sequence, state)?;
        self.store.commit_write(transaction)?;
        Ok(changed)
    }
    fn clear_offline(&self, client_id: &str) -> StoreResult<()> {
        let transaction = self.store.begin_write()?;
        offline::remove_queue(&transaction, client_id)?;
        notifications::admission::clear_wakeup(&transaction, client_id)?;
        self.store.commit_write(transaction)
    }
    fn purge_expired_offline(&self, now: std::time::Instant) -> StoreResult<usize> {
        let clients = self
            .store
            .scan_with(OFFLINE, None, |client_id, _| Ok(client_id))?;
        let mut removed = 0;
        for batch in clients.chunks(EXPIRY_PURGE_BATCH) {
            let transaction = self.store.begin_write()?;
            let mut batch_removed = 0;
            for client_id in batch {
                batch_removed += offline::purge_expired(&transaction, client_id, now)?;
            }
            if batch_removed > 0 {
                self.store.commit_write(transaction)?;
                removed += batch_removed;
            }
        }
        Ok(removed)
    }

    fn put_outbound(&self, client_id: &str, publish: &Publish) -> StoreResult<()> {
        self.put_outbound_state(client_id, &StoredOutbound::from_publish(publish.clone()))
    }
    fn put_outbound_state(&self, client_id: &str, state: &StoredOutbound) -> StoreResult<()> {
        outbound::put(&self.store, client_id, state)
    }
    fn clear_outbound(&self, client_id: &str, packet_id: u16) -> StoreResult<()> {
        self.store
            .write(OUTBOUND, key_client_pid(client_id, packet_id), None)
    }
    fn list_outbound(&self, client_id: &str) -> StoreResult<Vec<Publish>> {
        Ok(self
            .list_outbound_state(client_id)?
            .into_iter()
            .map(|state| state.publish)
            .collect())
    }
    fn list_outbound_state(&self, client_id: &str) -> StoreResult<Vec<StoredOutbound>> {
        outbound::list(&self.store, client_id)
    }
    fn put_inbound(&self, client_id: &str, publish: &Publish) -> StoreResult<()> {
        let pid = publish.packet_id.ok_or_else(corrupt)?;
        self.store.write(
            INBOUND,
            key_client_pid(client_id, pid.0),
            Some(encode_publish(publish)),
        )
    }
    fn clear_inbound(&self, client_id: &str, packet_id: u16) -> StoreResult<()> {
        self.store
            .write(INBOUND, key_client_pid(client_id, packet_id), None)
    }
    fn list_inbound(&self, client_id: &str) -> StoreResult<Vec<Publish>> {
        self.store
            .scan_with(INBOUND, Some(&prefix_client(client_id)), |_, bytes| {
                decode_publish(bytes).ok_or_else(corrupt)
            })
    }
}
