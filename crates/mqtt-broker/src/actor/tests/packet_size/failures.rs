use super::*;
use crate::store::{InMemoryMessageStore, MessageStore, OfflineLimits, StoreResult, StoredOffline};
use mqtt_session::session::StoredOutbound;

struct FailedCleanup {
    inner: InMemoryMessageStore,
}

impl MessageStore for FailedCleanup {
    fn enqueue_offline(
        &self,
        id: &str,
        m: &Message,
        expiry: Option<Instant>,
        limits: OfflineLimits,
    ) -> StoreResult<bool> {
        self.inner.enqueue_offline(id, m, expiry, limits)
    }
    fn next_offline(&self, id: &str) -> StoreResult<Option<StoredOffline>> {
        self.inner.next_offline(id)
    }
    fn promote_offline(&self, _: &str, _: u64, _: Option<&StoredOutbound>) -> StoreResult<bool> {
        Err(BrokerError::Store("injected discard failure".into()))
    }
    fn clear_offline(&self, id: &str) -> StoreResult<()> {
        self.inner.clear_offline(id)
    }
    fn purge_expired_offline(&self, now: Instant) -> StoreResult<usize> {
        self.inner.purge_expired_offline(now)
    }
    fn put_outbound(&self, id: &str, p: &Publish) -> StoreResult<()> {
        self.inner.put_outbound(id, p)
    }
    fn put_outbound_state(&self, id: &str, s: &StoredOutbound) -> StoreResult<()> {
        self.inner.put_outbound_state(id, s)
    }
    fn clear_outbound(&self, _: &str, _: u16) -> StoreResult<()> {
        Err(BrokerError::Store("injected clear failure".into()))
    }
    fn list_outbound(&self, id: &str) -> StoreResult<Vec<Publish>> {
        self.inner.list_outbound(id)
    }
    fn list_outbound_state(&self, id: &str) -> StoreResult<Vec<StoredOutbound>> {
        self.inner.list_outbound_state(id)
    }
    fn put_inbound(&self, id: &str, p: &Publish) -> StoreResult<()> {
        self.inner.put_inbound(id, p)
    }
    fn clear_inbound(&self, id: &str, pid: u16) -> StoreResult<()> {
        self.inner.clear_inbound(id, pid)
    }
    fn list_inbound(&self, id: &str) -> StoreResult<Vec<Publish>> {
        self.inner.list_inbound(id)
    }
}

#[tokio::test]
async fn failed_durable_discard_closes_without_advancing_ownership() {
    for restored in [false, true] {
        let messages = Arc::new(FailedCleanup {
            inner: InMemoryMessageStore::default(),
        });
        let shared = Arc::new(
            BrokerShared::builder(BrokerConfig::default())
                .router(Arc::new(mqtt_router::Router::new(
                    super::super::RouterStrategy::RoundRobin,
                )))
                .messages(messages.clone())
                .build()
                .unwrap(),
        );
        shared
            .sessions
            .save_session(&StoredSession::new("size", false).principal("anonymous"))
            .unwrap();
        for (index, size) in [64, 1].into_iter().enumerate() {
            if restored {
                messages
                    .put_outbound(
                        "size",
                        &Publish::new(
                            TopicName::new("t").unwrap(),
                            Bytes::from(vec![0; size]),
                            QoS::AtLeastOnce,
                        )
                        .packet_id(Some(PacketId(index as u16 + 1))),
                    )
                    .unwrap();
            } else {
                messages
                    .enqueue_offline(
                        "size",
                        &message(size),
                        None,
                        OfflineLimits {
                            max_entries: 10,
                            max_bytes: 4096,
                            drop_old: false,
                        },
                    )
                    .unwrap();
            }
        }
        let mut connect = request("size", 16).clean_start(false);
        connect
            .props
            .insert(Property::SessionExpiryInterval(60))
            .unwrap();
        let (mut peer, task) = open(&shared, connect).await;
        if !restored {
            assert!(matches!(next(&mut peer).await, Some(Packet::Connack(_))));
        }
        assert!(next(&mut peer).await.is_none());
        assert!(matches!(task.await.unwrap(), Err(BrokerError::Store(_))));
        if restored {
            assert_eq!(messages.list_outbound_state("size").unwrap().len(), 2);
        } else {
            assert_eq!(
                messages
                    .next_offline("size")
                    .unwrap()
                    .unwrap()
                    .message
                    .payload
                    .len(),
                64
            );
            assert!(messages.list_outbound_state("size").unwrap().is_empty());
        }
    }
}
