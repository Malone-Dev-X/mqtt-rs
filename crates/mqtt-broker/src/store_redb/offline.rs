use super::*;
use mqtt_proto::Message;
use mqtt_session::session::StoredOutbound;
use redb::ReadableTable;

impl RedbMessageStore {
    // Both tables share one commit: a crash sees either the queued message or its exchange.
    pub(super) fn edit_offline(
        &self,
        client_id: &str,
        edit: impl FnOnce(&mut OfflineQueue) -> StoreResult<bool>,
        outbound_state: Option<&StoredOutbound>,
    ) -> StoreResult<bool> {
        let transaction = self.store.db.begin_write().map_err(store_error)?;
        let changed = Self::edit_queue(&transaction, client_id, edit)?;
        if let Some(state) = outbound_state.filter(|_| changed) {
            let pid = state.publish.packet_id.ok_or_else(corrupt)?;
            transaction
                .open_table(OUTBOUND)
                .map_err(store_error)?
                .insert(key_client_pid(client_id, pid.0), outbound::encode(state))
                .map_err(store_error)?;
        }
        transaction.commit().map_err(store_error)?;
        Ok(changed)
    }

    pub(super) fn edit_queue(
        transaction: &redb::WriteTransaction,
        client_id: &str,
        edit: impl FnOnce(&mut OfflineQueue) -> StoreResult<bool>,
    ) -> StoreResult<bool> {
        let mut table = transaction.open_table(OFFLINE).map_err(store_error)?;
        let mut queue = table
            .get(client_id.to_owned())
            .map_err(store_error)?
            .map(|value| decode(&value.value()).ok_or_else(corrupt))
            .transpose()?
            .unwrap_or_default();
        let changed = edit(&mut queue)?;
        if changed {
            if queue.is_empty() {
                table.remove(client_id.to_owned()).map_err(store_error)?;
                drop(table);
                notifications::admission::clear_wakeup(transaction, client_id)?;
            } else {
                table
                    .insert(client_id.to_owned(), encode(&queue))
                    .map_err(store_error)?;
            }
        }
        Ok(changed)
    }
}

pub(super) fn encode(queue: &OfflineQueue) -> Vec<u8> {
    let mut bytes = queue.next_sequence().to_le_bytes().to_vec();
    for entry in queue.iter() {
        bytes.extend_from_slice(&entry.sequence.to_le_bytes());
        encode_expiry(entry.expiry_at, &mut bytes);
        let message = &entry.message;
        let publish = Publish::new(message.topic.clone(), message.payload.clone(), message.qos)
            .retain(message.retain)
            .props(message.properties.clone());
        let publish = encode_publish(&publish);
        bytes.extend_from_slice(&(publish.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&publish);
    }
    bytes
}

pub(super) fn decode(bytes: &[u8]) -> Option<OfflineQueue> {
    let (sequence, mut bytes) = take(bytes, 8)?;
    let next_sequence = u64::from_le_bytes(sequence.try_into().ok()?);
    let mut queue = OfflineQueue::with_next_sequence(next_sequence);
    while !bytes.is_empty() {
        let (sequence, rest) = take(bytes, 8)?;
        let sequence = u64::from_le_bytes(sequence.try_into().ok()?);
        if sequence >= next_sequence || queue.back().is_some_and(|entry| entry.sequence >= sequence)
        {
            return None;
        }
        let (expiry, rest) = take(rest, 8)?;
        let expiry_at = decode_expiry(expiry)?;
        let (rest, length) = u32_le(rest)?;
        let (publish, rest) = take(rest, length as usize)?;
        let publish = decode_publish(publish)?;
        queue.push_back(StoredOffline {
            sequence,
            expiry_at,
            message: Message::new(publish.topic, publish.payload, publish.qos)
                .retain(publish.retain)
                .properties(publish.props),
        });
        bytes = rest;
    }
    Some(queue)
}
