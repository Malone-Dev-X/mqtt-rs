use super::*;
use crate::store::{SessionStore, StoreResult, StoredWill};
use std::sync::atomic::AtomicUsize;

struct FailSecondRead(Arc<dyn SessionStore>, AtomicUsize);

impl SessionStore for FailSecondRead {
    fn load_session(&self, id: &str) -> StoreResult<Option<StoredSession>> {
        if self.1.fetch_add(1, Ordering::Relaxed) == 1 {
            return Err(crate::error::BrokerError::Store(
                "second recipient unavailable".into(),
            ));
        }
        self.0.load_session(id)
    }
    fn save_session(&self, session: &StoredSession) -> StoreResult<()> {
        self.0.save_session(session)
    }
    fn delete_session(&self, id: &str) -> StoreResult<()> {
        self.0.delete_session(id)
    }
    fn expired_sessions(&self, now: Instant) -> StoreResult<Vec<String>> {
        self.0.expired_sessions(now)
    }
    fn list_sessions(&self) -> StoreResult<Vec<StoredSession>> {
        self.0.list_sessions()
    }
    fn list_wills(&self) -> StoreResult<Vec<StoredWill>> {
        self.0.list_wills()
    }
    fn save_will(&self, record: &StoredWill) -> StoreResult<()> {
        self.0.save_will(record)
    }
    fn delete_will(&self, _: &str) -> StoreResult<()> {
        Err(crate::BrokerError::Store("standalone delete failed".into()))
    }
}

#[tokio::test]
async fn failed_recipient_lookup_leaves_all_queues_empty_for_restart() {
    let db = Database::new();
    let mut shared = db.broker();
    let recipients = ["first", "second"];
    for id in recipients {
        shared
            .sessions
            .save_session(
                &StoredSession::new(id, false)
                    .principal("anonymous")
                    .subscriptions(vec![mqtt_proto::packet::SubRequest {
                        filter: mqtt_proto::TopicFilter::new("state/will").unwrap(),
                        options: SubscribeOptions::new(QoS::AtLeastOnce),
                    }]),
            )
            .unwrap();
    }
    shared
        .sessions
        .save_will(&StoredWill {
            id: 1,
            identity: crate::auth::Identity {
                client_id: "owner".into(),
                principal: "anonymous".into(),
                groups: Vec::new(),
            },
            message: mqtt_proto::Message::new(
                TopicName::new("state/will").unwrap(),
                Bytes::from_static(b"gone"),
                QoS::AtLeastOnce,
            )
            .retain(true),
            deadline: Instant::now(),
        })
        .unwrap();
    drop(shared);
    shared = db.broker();
    let sessions = shared.sessions.clone();
    Arc::get_mut(&mut shared).unwrap().sessions =
        Arc::new(FailSecondRead(sessions, AtomicUsize::new(0)));
    assert!(recover(&shared).await.is_err());
    super::super::quiesce(&shared).await;
    drop(shared);
    let mut shared = db.broker();
    assert!(retained(&shared).is_none());
    assert_eq!(shared.sessions.list_wills().unwrap().len(), 1);
    for id in recipients {
        assert!(shared.messages.next_offline(id).unwrap().is_none());
    }
    let original = shared.sessions.clone();
    Arc::get_mut(&mut shared).unwrap().sessions =
        Arc::new(FailSecondRead(original.clone(), AtomicUsize::new(2)));
    // A replaced store must retain control of deletion, even with a redb configuration.
    assert!(recover(&shared).await.is_err());
    assert_eq!(original.list_wills().unwrap().len(), 1);
    Arc::get_mut(&mut shared).unwrap().sessions = original;
    recover(&shared).await.unwrap();
    super::super::quiesce(&shared).await;
    drop(shared);
    let shared = db.broker();
    assert!(retained(&shared).is_some());
    assert!(shared.sessions.list_wills().unwrap().is_empty());
    recover(&shared).await.unwrap();
    for id in recipients {
        let head = shared.messages.next_offline(id).unwrap().unwrap();
        assert_eq!(head.message.payload, Bytes::from_static(b"gone"));
        assert!(
            shared
                .messages
                .promote_offline(id, head.sequence, None)
                .unwrap()
        );
        assert!(shared.messages.next_offline(id).unwrap().is_none());
    }
}
