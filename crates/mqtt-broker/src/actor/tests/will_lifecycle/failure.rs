use super::*;
use crate::store::{SessionStore, StoreResult};
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct FailFirstDelete(AtomicUsize, Option<crate::StoredWill>);

impl SessionStore for FailFirstDelete {
    fn list_wills(&self) -> StoreResult<Vec<crate::StoredWill>> {
        if self.0.load(Ordering::Relaxed) >= 2 {
            return Ok(Vec::new());
        }
        Ok(self.1.iter().cloned().collect())
    }
    fn delete_will(&self, _: &str) -> StoreResult<()> {
        if self.0.fetch_add(1, Ordering::Relaxed) == 0 {
            return Err(crate::error::BrokerError::Store("delete failed".into()));
        }
        Ok(())
    }
    fn save_session(&self, _: &StoredSession) -> StoreResult<()> {
        Ok(())
    }
    fn load_session(&self, _: &str) -> StoreResult<Option<StoredSession>> {
        Ok(None)
    }
    fn delete_session(&self, _: &str) -> StoreResult<()> {
        Ok(())
    }
    fn expired_sessions(&self, _: Instant) -> StoreResult<Vec<String>> {
        Ok(Vec::new())
    }
    fn list_sessions(&self) -> StoreResult<Vec<StoredSession>> {
        Ok(Vec::new())
    }
}

fn broker(sessions: &Arc<FailFirstDelete>) -> Arc<BrokerShared> {
    Arc::new(
        BrokerShared::builder(BrokerConfig::default())
            .router(Arc::new(mqtt_router::Router::new(
                RouterStrategy::RoundRobin,
            )))
            .sessions(sessions.clone())
            .build()
            .unwrap(),
    )
}

#[tokio::test]
async fn retrying_listener_recovery_only_deletes_the_routed_will() {
    use crate::actor::will::recover;
    let will = request(true, 60, Some(2)).will.unwrap();
    let record = crate::StoredWill {
        id: 1,
        identity: crate::auth::Identity {
            client_id: "will-owner".into(),
            principal: "alice".into(),
            groups: Vec::new(),
        },
        message: mqtt_proto::Message::new(will.topic, will.payload, will.qos).retain(true),
        deadline: Instant::now(),
    };
    let sessions = Arc::new(FailFirstDelete(AtomicUsize::new(0), Some(record)));
    let shared = broker(&sessions);
    assert!(recover(&shared).await.is_err());
    assert!(retained(&shared).is_some());
    recover(&shared).await.unwrap();
    assert!(sessions.list_wills().unwrap().is_empty());
    assert_eq!(shared.sys_messages_recv.load(Ordering::Relaxed), 1);
}

#[tokio::test(start_paused = true)]
async fn retrying_will_deletion_does_not_repeat_fanout() {
    let sessions = Arc::new(FailFirstDelete::default());
    let shared = broker(&sessions);
    let (peer, task) = open(&shared, request(true, 60, Some(2))).await;
    drop(peer);
    task.await.unwrap();
    advance(2).await;
    assert!(retained(&shared).is_some());
    advance(6).await;
    assert_eq!(sessions.0.load(Ordering::Relaxed), 2);
    assert_eq!(shared.sys_messages_recv.load(Ordering::Relaxed), 1);
}
