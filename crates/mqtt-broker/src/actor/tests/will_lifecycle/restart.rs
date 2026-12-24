use super::*;
use crate::actor::will::recover;
use crate::{StoreBackend, shared_with_backend};
use std::sync::atomic::Ordering;
mod dispatch;
mod fanout;
mod flow;
mod ownership;
mod saturation;

#[tokio::test(start_paused = true)]
async fn runtime_delayed_will_uses_a_durable_wakeup_for_offline_receiver() {
    let db = Database::new();
    let shared = db.broker();
    let mut session = StoredSession::new("receiver", false).principal("receiver");
    session.generation = 77;
    shared.sessions.save_session(&session).unwrap();
    shared.router.subscribe_with_generation(
        mqtt_router::SubscribeEntry {
            client_id: "receiver".into(),
            filter: mqtt_proto::TopicFilter::new("state/#").unwrap(),
            options: mqtt_proto::SubscribeOptions::new(QoS::AtLeastOnce),
            shared_group: None,
        },
        77,
    );
    let mut connect = request(true, 60, Some(2));
    connect.will.as_mut().unwrap().qos = QoS::AtLeastOnce;
    let (peer, task) = open(&shared, connect).await;
    drop(peer);
    task.await.unwrap();
    advance(3).await;
    settle(&shared).await;
    assert!(shared.sessions.list_wills().unwrap().is_empty());
    assert!(shared.messages.next_offline("receiver").unwrap().is_some());
    assert_eq!(
        shared
            .recovery_db()
            .unwrap()
            .notification_batch(None, 128)
            .unwrap()
            .len(),
        1
    );
}

struct Database(std::path::PathBuf);

impl Database {
    fn new() -> Self {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        Self(std::env::temp_dir().join(format!("mqtt-will-{}-{unique}.redb", std::process::id())))
    }
    fn broker(&self) -> Arc<BrokerShared> {
        shared_with_backend(BrokerConfig {
            store_backend: StoreBackend::Redb(self.0.clone()),
            ..BrokerConfig::default()
        })
        .unwrap()
    }
    async fn schedule(&self) {
        let shared = self.broker();
        let (peer, task) = open(&shared, request(true, 60, Some(30))).await;
        drop(peer);
        task.await.unwrap();
        assert_eq!(shared.sessions.list_wills().unwrap().len(), 1);
        quiesce(&shared).await;
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[tokio::test(start_paused = true)]
async fn restart_uses_remaining_time_and_consumes_the_record_once() {
    let db = Database::new();
    db.schedule().await;
    let shared = db.broker();
    let mut record = shared.sessions.list_wills().unwrap().pop().unwrap();
    assert_eq!(record.identity.client_id, "will-owner");
    // Simulate downtime by bringing the persisted deadline closer.
    record.deadline = Instant::now() + Duration::from_secs(5);
    shared.sessions.save_will(&record).unwrap();
    quiesce(&shared).await;
    drop(shared);
    let shared = db.broker();
    let (first, second) = tokio::join!(recover(&shared), recover(&shared));
    first.unwrap();
    second.unwrap();
    advance(3).await;
    assert!(retained(&shared).is_none());
    advance(3).await;
    settle(&shared).await;
    let message = retained(&shared).unwrap();
    assert_eq!(
        message.properties.get(PropertyId::ContentType),
        Some(&Property::ContentType("text/plain".into()))
    );
    assert!(
        message
            .properties
            .get(PropertyId::WillDelayInterval)
            .is_none()
    );
    assert_eq!(shared.sys_messages_recv.load(Ordering::Relaxed), 1);
    quiesce(&shared).await;
    drop(shared);
    let shared = db.broker();
    assert!(shared.sessions.list_wills().unwrap().is_empty());
    recover(&shared).await.unwrap();
    advance(31).await;
    assert_eq!(shared.sys_messages_recv.load(Ordering::Relaxed), 0);
}

#[tokio::test(start_paused = true)]
async fn restart_resume_cancels_and_clean_start_publishes_durably() {
    for clean in [false, true] {
        let db = Database::new();
        db.schedule().await;
        let shared = db.broker();
        let (peer, task) = open(&shared, request(clean, 60, None)).await;
        assert_eq!(retained(&shared).is_some(), clean);
        drop(peer);
        task.await.unwrap();
        quiesce(&shared).await;
        drop(shared);
        let shared = db.broker();
        assert!(shared.sessions.list_wills().unwrap().is_empty());
        recover(&shared).await.unwrap();
        advance(31).await;
        assert_eq!(retained(&shared).is_some(), clean);
        assert_eq!(shared.sys_messages_recv.load(Ordering::Relaxed), 0);
        quiesce(&shared).await;
    }
}

/// Graceful shutdown must still persist the final session snapshot: connection cleanup runs
/// *after* `request_shutdown`, so the store thread must stay available for those writes
/// (stopping it early makes the cleanup save fail and loses the Session Expiry anchor).
#[tokio::test]
async fn graceful_shutdown_persists_the_final_session_snapshot() {
    let db = Database::new();
    let shared = db.broker();
    let mut connect = request(false, 60, None);
    connect.client_id = "shutdown-persist".into();
    let (peer, task) = open(&shared, connect).await;
    shared.request_shutdown();
    task.await.unwrap();
    let stored = shared
        .sessions
        .load_session("shutdown-persist")
        .unwrap()
        .unwrap();
    assert!(
        stored.expiry_at.is_some(),
        "graceful shutdown must anchor Session Expiry"
    );
    drop(peer);
    drop(shared);
}
