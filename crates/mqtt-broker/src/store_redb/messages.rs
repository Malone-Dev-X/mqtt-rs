use super::*;
use mqtt_session::session::StoredOutbound;

impl MessageStore for RedbMessageStore {
    fn enqueue_recovered(
        &self,
        deliveries: &[crate::deliver::RoutedPublish],
        expiry_at: Option<std::time::Instant>,
        limits: OfflineLimits,
    ) -> StoreResult<usize> {
        let transaction = self.store.db.begin_write().map_err(store_error)?;
        let accepted = super::recovery::enqueue(&transaction, deliveries, expiry_at, limits)?;
        transaction.commit().map_err(store_error)?;
        Ok(accepted)
    }
    fn enqueue_offline(
        &self,
        client_id: &str,
        message: &mqtt_proto::Message,
        expiry_at: Option<std::time::Instant>,
        limits: OfflineLimits,
    ) -> StoreResult<bool> {
        self.edit_offline(
            client_id,
            |queue| Ok(queue.push(message, expiry_at, limits)),
            None,
        )
    }
    fn next_offline(&self, client_id: &str) -> StoreResult<Option<StoredOffline>> {
        Ok(self
            .store
            .read(OFFLINE, client_id.to_owned())?
            .map(|bytes| offline::decode(&bytes).ok_or_else(corrupt))
            .transpose()?
            .and_then(|queue| queue.front().cloned()))
    }
    fn promote_offline(
        &self,
        client_id: &str,
        sequence: u64,
        state: Option<&StoredOutbound>,
    ) -> StoreResult<bool> {
        self.edit_offline(
            client_id,
            |queue| {
                if queue.front().is_none_or(|entry| entry.sequence != sequence) {
                    return Ok(false);
                }
                queue.pop_front();
                Ok(true)
            },
            state,
        )
    }
    fn clear_offline(&self, client_id: &str) -> StoreResult<()> {
        let transaction = self.store.db.begin_write().map_err(store_error)?;
        transaction
            .open_table(OFFLINE)
            .map_err(store_error)?
            .remove(client_id.to_owned())
            .map_err(store_error)?;
        notifications::admission::clear_wakeup(&transaction, client_id)?;
        transaction.commit().map_err(store_error)
    }
    fn purge_expired_offline(&self, now: std::time::Instant) -> StoreResult<usize> {
        let mut removed = 0;
        for (client_id, _) in self.store.scan(OFFLINE, None)? {
            self.edit_offline(
                &client_id,
                |queue| {
                    let before = queue.len();
                    queue.retain(|entry| entry.expiry_at.is_none_or(|at| at > now));
                    removed += before - queue.len();
                    Ok(before != queue.len())
                },
                None,
            )?;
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
            .scan(INBOUND, Some(&prefix_client(client_id)))?
            .into_iter()
            .map(|(_, bytes)| decode_publish(&bytes).ok_or_else(corrupt))
            .collect()
    }
}
