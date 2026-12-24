use super::{Observed, checked};
use crate::store::{MessageStore, OfflineLimits, StoreResult, StoredOffline};
use mqtt_proto::{Message, packet::Publish};
use mqtt_session::session::StoredOutbound;
use std::time::Instant;

impl MessageStore for Observed<dyn MessageStore> {
    fn enqueue_recovered(
        &self,
        deliveries: &[crate::deliver::RoutedPublish],
        expiry_at: Option<Instant>,
        limits: OfflineLimits,
    ) -> StoreResult<usize> {
        checked(
            self.0.enqueue_recovered(deliveries, expiry_at, limits),
            "message",
            "enqueue_recovered",
        )
    }
    fn put_outbound(&self, id: &str, publish: &Publish) -> StoreResult<()> {
        checked(self.0.put_outbound(id, publish), "message", "put_outbound")
    }
    fn put_outbound_state(&self, id: &str, state: &StoredOutbound) -> StoreResult<()> {
        checked(
            self.0.put_outbound_state(id, state),
            "message",
            "put_outbound_state",
        )
    }
    fn clear_outbound(&self, id: &str, pid: u16) -> StoreResult<()> {
        checked(self.0.clear_outbound(id, pid), "message", "clear_outbound")
    }
    fn list_outbound(&self, id: &str) -> StoreResult<Vec<Publish>> {
        checked(self.0.list_outbound(id), "message", "list_outbound")
    }
    fn list_outbound_state(&self, id: &str) -> StoreResult<Vec<StoredOutbound>> {
        checked(
            self.0.list_outbound_state(id),
            "message",
            "list_outbound_state",
        )
    }
    fn put_inbound(&self, id: &str, publish: &Publish) -> StoreResult<()> {
        checked(self.0.put_inbound(id, publish), "message", "put_inbound")
    }
    fn clear_inbound(&self, id: &str, pid: u16) -> StoreResult<()> {
        checked(self.0.clear_inbound(id, pid), "message", "clear_inbound")
    }
    fn list_inbound(&self, id: &str) -> StoreResult<Vec<Publish>> {
        checked(self.0.list_inbound(id), "message", "list_inbound")
    }
    fn enqueue_offline(
        &self,
        id: &str,
        message: &Message,
        expiry: Option<Instant>,
        limits: OfflineLimits,
    ) -> StoreResult<bool> {
        checked(
            self.0.enqueue_offline(id, message, expiry, limits),
            "message",
            "enqueue_offline",
        )
    }
    fn next_offline(&self, id: &str) -> StoreResult<Option<StoredOffline>> {
        checked(self.0.next_offline(id), "message", "next_offline")
    }
    fn promote_offline(
        &self,
        id: &str,
        sequence: u64,
        state: Option<&StoredOutbound>,
    ) -> StoreResult<bool> {
        checked(
            self.0.promote_offline(id, sequence, state),
            "message",
            "promote_offline",
        )
    }
    fn clear_offline(&self, id: &str) -> StoreResult<()> {
        checked(self.0.clear_offline(id), "message", "clear_offline")
    }
    fn purge_expired_offline(&self, now: Instant) -> StoreResult<usize> {
        checked(
            self.0.purge_expired_offline(now),
            "message",
            "purge_offline",
        )
    }
}
