A storage backend must preserve the complete outbound exchange state.

The state methods must round-trip the `StoredOutbound` publication, handshake
phase, and sequence. A PUBLISH-only implementation cannot use the legacy
methods as a substitute because recovery depends on the phase and order.

```compile_fail
use mqtt_broker::{BrokerError, MessageStore};
use mqtt_broker::store::{OfflineLimits, StoredOffline};
use mqtt_proto::packet::Publish;
use mqtt_proto::Message;
use mqtt_session::session::StoredOutbound;
use std::time::Instant;

struct PublishOnlyStore;

impl MessageStore for PublishOnlyStore {
    fn put_outbound(&self, _: &str, _: &Publish) -> Result<(), BrokerError> {
        unimplemented!()
    }
    fn clear_outbound(&self, _: &str, _: u16) -> Result<(), BrokerError> {
        unimplemented!()
    }
    fn list_outbound(&self, _: &str) -> Result<Vec<Publish>, BrokerError> {
        unimplemented!()
    }
    fn put_inbound(&self, _: &str, _: &Publish) -> Result<(), BrokerError> {
        unimplemented!()
    }
    fn clear_inbound(&self, _: &str, _: u16) -> Result<(), BrokerError> {
        unimplemented!()
    }
    fn list_inbound(&self, _: &str) -> Result<Vec<Publish>, BrokerError> {
        unimplemented!()
    }
    fn enqueue_offline(
        &self,
        _: &str,
        _: &Message,
        _: Option<Instant>,
        _: OfflineLimits,
    ) -> Result<bool, BrokerError> {
        unimplemented!()
    }
    fn next_offline(&self, _: &str) -> Result<Option<StoredOffline>, BrokerError> {
        unimplemented!()
    }
    fn promote_offline(
        &self,
        _: &str,
        _: u64,
        _: Option<&StoredOutbound>,
    ) -> Result<bool, BrokerError> {
        unimplemented!()
    }
    fn clear_offline(&self, _: &str) -> Result<(), BrokerError> {
        unimplemented!()
    }
    fn purge_expired_offline(&self, _: Instant) -> Result<usize, BrokerError> {
        unimplemented!()
    }
}
```
