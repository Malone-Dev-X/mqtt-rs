use std::{collections::HashMap, sync::RwLock};

use mqtt_proto::packet::Publish;
use mqtt_session::session::StoredOutbound;

use super::{OfflineLimits, OfflineQueue, StoreResult, StoredOffline, poisoned};

#[doc = include_str!("message_store.md")]
pub trait MessageStore: Send + Sync + 'static {
    /// Enqueue one recovered publication for eligible offline recipients. The default
    /// commits individually. Transactional backends can commit the batch together.
    fn enqueue_recovered(
        &self,
        deliveries: &[crate::deliver::RoutedPublish],
        expiry_at: Option<std::time::Instant>,
        limits: OfflineLimits,
    ) -> StoreResult<usize> {
        let mut accepted = 0;
        for delivery in deliveries {
            accepted += usize::from(self.enqueue_offline(
                &delivery.client_id,
                &delivery.msg,
                expiry_at,
                limits,
            )?);
        }
        Ok(accepted)
    }
    /// Store or replace an outbound QoS 1/2 exchange for a client and packet ID.
    fn put_outbound(&self, client_id: &str, publish: &Publish) -> StoreResult<()>;
    /// Delete the outbound exchange for a client and packet ID.
    fn clear_outbound(&self, client_id: &str, packet_id: u16) -> StoreResult<()>;
    /// List stored outbound exchanges for a client.
    fn list_outbound(&self, client_id: &str) -> StoreResult<Vec<Publish>>;
    /// Store an outbound exchange with its handshake phase and original send sequence.
    fn put_outbound_state(&self, client_id: &str, state: &StoredOutbound) -> StoreResult<()>;
    /// List stored outbound exchange states for a client.
    fn list_outbound_state(&self, client_id: &str) -> StoreResult<Vec<StoredOutbound>>;
    /// Persist an inbound QoS 2 publication before PUBREC.
    fn put_inbound(&self, client_id: &str, publish: &Publish) -> StoreResult<()>;
    /// Delete the persisted inbound QoS 2 record for a client and packet ID.
    fn clear_inbound(&self, client_id: &str, packet_id: u16) -> StoreResult<()>;
    /// List persisted inbound QoS 2 publications for a client.
    fn list_inbound(&self, client_id: &str) -> StoreResult<Vec<Publish>>;
    /// Enqueue one offline message if it fits the limits; return whether it was accepted.
    fn enqueue_offline(
        &self,
        client_id: &str,
        message: &mqtt_proto::Message,
        expiry_at: Option<std::time::Instant>,
        limits: OfflineLimits,
    ) -> StoreResult<bool>;
    /// Return the front offline entry without removing it.
    fn next_offline(&self, client_id: &str) -> StoreResult<Option<StoredOffline>>;
    /// Atomically remove the queue entry and, when present, commit its outbound exchange.
    fn promote_offline(
        &self,
        client_id: &str,
        sequence: u64,
        state: Option<&StoredOutbound>,
    ) -> StoreResult<bool>;
    /// Remove all queued offline messages for a client.
    fn clear_offline(&self, client_id: &str) -> StoreResult<()>;
    /// Remove expired offline messages and return the number removed.
    fn purge_expired_offline(&self, now: std::time::Instant) -> StoreResult<usize>;
}

/// In-memory message, offline, and exchange store.
#[derive(Debug, Default)]
pub struct InMemoryMessageStore {
    outbound: RwLock<HashMap<String, HashMap<u16, StoredOutbound>>>,
    inbound: RwLock<HashMap<String, HashMap<u16, Publish>>>,
    offline: RwLock<HashMap<String, OfflineQueue>>,
}

impl MessageStore for InMemoryMessageStore {
    fn enqueue_offline(
        &self,
        client_id: &str,
        message: &mqtt_proto::Message,
        expiry_at: Option<std::time::Instant>,
        limits: OfflineLimits,
    ) -> StoreResult<bool> {
        Ok(self
            .offline
            .write()
            .map_err(poisoned)?
            .entry(client_id.to_owned())
            .or_default()
            .push(message, expiry_at, limits))
    }

    fn next_offline(&self, client_id: &str) -> StoreResult<Option<StoredOffline>> {
        Ok(self
            .offline
            .read()
            .map_err(poisoned)?
            .get(client_id)
            .and_then(|queue| queue.front().cloned()))
    }

    fn promote_offline(
        &self,
        client_id: &str,
        sequence: u64,
        state: Option<&StoredOutbound>,
    ) -> StoreResult<bool> {
        let mut queues = self.offline.write().map_err(poisoned)?;
        let Some(queue) = queues.get_mut(client_id) else {
            return Ok(false);
        };
        if queue.front().is_none_or(|entry| entry.sequence != sequence) {
            return Ok(false);
        }
        let mut outbound = self.outbound.write().map_err(poisoned)?;
        if let Some(state) = state {
            let pid = state.publish.packet_id.ok_or_else(|| {
                crate::error::BrokerError::Store(
                    crate::error::BrokerStoreError::OutboundMissingPacketId,
                )
            })?;
            outbound
                .entry(client_id.to_owned())
                .or_default()
                .insert(pid.0, state.clone());
        }
        queue.pop_front();
        if queue.is_empty() {
            queues.remove(client_id);
        }
        Ok(true)
    }

    fn clear_offline(&self, client_id: &str) -> StoreResult<()> {
        self.offline.write().map_err(poisoned)?.remove(client_id);
        Ok(())
    }

    fn purge_expired_offline(&self, now: std::time::Instant) -> StoreResult<usize> {
        let mut queues = self.offline.write().map_err(poisoned)?;
        let mut removed = 0;
        queues.retain(|_, queue| {
            let before = queue.len();
            queue.retain(|entry| entry.expiry_at.is_none_or(|at| at > now));
            removed += before - queue.len();
            !queue.is_empty()
        });
        Ok(removed)
    }

    fn put_outbound(&self, client_id: &str, publish: &Publish) -> StoreResult<()> {
        self.put_outbound_state(client_id, &StoredOutbound::from_publish(publish.clone()))
    }

    fn put_outbound_state(&self, client_id: &str, state: &StoredOutbound) -> StoreResult<()> {
        let pid = state.publish.packet_id.ok_or_else(|| {
            crate::error::BrokerError::Store(
                crate::error::BrokerStoreError::OutboundMissingPacketId,
            )
        })?;
        self.outbound
            .write()
            .map_err(poisoned)?
            .entry(client_id.to_owned())
            .or_default()
            .insert(pid.0, state.clone());
        Ok(())
    }

    fn clear_outbound(&self, client_id: &str, packet_id: u16) -> StoreResult<()> {
        let mut clients = self.outbound.write().map_err(poisoned)?;
        if let Some(messages) = clients.get_mut(client_id) {
            messages.remove(&packet_id);
            if messages.is_empty() {
                clients.remove(client_id);
            }
        }
        Ok(())
    }

    fn list_outbound(&self, client_id: &str) -> StoreResult<Vec<Publish>> {
        Ok(self
            .list_outbound_state(client_id)?
            .into_iter()
            .map(|state| state.publish)
            .collect())
    }

    fn list_outbound_state(&self, client_id: &str) -> StoreResult<Vec<StoredOutbound>> {
        Ok(self
            .outbound
            .read()
            .map_err(poisoned)?
            .get(client_id)
            .map(|messages| messages.values().cloned().collect())
            .unwrap_or_default())
    }

    fn put_inbound(&self, client_id: &str, publish: &Publish) -> StoreResult<()> {
        let pid = publish.packet_id.ok_or_else(|| {
            crate::error::BrokerError::Store(crate::error::BrokerStoreError::InboundMissingPacketId)
        })?;
        self.inbound
            .write()
            .map_err(poisoned)?
            .entry(client_id.to_owned())
            .or_default()
            .insert(pid.0, publish.clone());
        Ok(())
    }

    fn clear_inbound(&self, client_id: &str, packet_id: u16) -> StoreResult<()> {
        let mut clients = self.inbound.write().map_err(poisoned)?;
        if let Some(messages) = clients.get_mut(client_id) {
            messages.remove(&packet_id);
            if messages.is_empty() {
                clients.remove(client_id);
            }
        }
        Ok(())
    }

    fn list_inbound(&self, client_id: &str) -> StoreResult<Vec<Publish>> {
        Ok(self
            .inbound
            .read()
            .map_err(poisoned)?
            .get(client_id)
            .map(|messages| messages.values().cloned().collect())
            .unwrap_or_default())
    }
}
