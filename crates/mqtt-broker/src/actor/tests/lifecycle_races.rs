use super::*;
use crate::store::{InMemorySessionStore, SessionStore, StoreResult};
use std::sync::Mutex;

struct Pause {
    entered: tokio::sync::oneshot::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

#[derive(Default)]
struct PausedSessions {
    inner: InMemorySessionStore,
    save: Mutex<Option<Pause>>,
    scan: Mutex<Option<Pause>>,
}

impl SessionStore for PausedSessions {
    fn save_session(&self, session: &StoredSession) -> StoreResult<()> {
        if session.expiry_at.is_some() {
            let pause = self.save.lock().unwrap().take();
            if let Some(pause) = pause {
                pause.entered.send(()).unwrap();
                pause.release.recv_timeout(Duration::from_secs(5)).unwrap();
            }
        }
        self.inner.save_session(session)
    }
    fn load_session(&self, id: &str) -> StoreResult<Option<StoredSession>> {
        self.inner.load_session(id)
    }
    fn delete_session(&self, id: &str) -> StoreResult<()> {
        self.inner.delete_session(id)
    }
    fn expired_sessions(&self, now: Instant) -> StoreResult<Vec<String>> {
        let expired = self.inner.expired_sessions(now)?;
        let pause = self.scan.lock().unwrap().take();
        if let Some(pause) = pause {
            pause.entered.send(()).unwrap();
            pause.release.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        Ok(expired)
    }
    fn list_sessions(&self) -> StoreResult<Vec<StoredSession>> {
        self.inner.list_sessions()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconnect_waits_while_predecessor_finalizes_storage() {
    let sessions = Arc::new(PausedSessions::default());
    let shared = Arc::new(
        BrokerShared::builder(BrokerConfig::default())
            .router(Arc::new(mqtt_router::Router::new(
                RouterStrategy::RoundRobin,
            )))
            .sessions(sessions.clone())
            .build()
            .unwrap(),
    );
    let mut connect = Connect::new(ProtocolVersion::V5, "finalizing").clean_start(false);
    connect
        .props
        .insert(Property::SessionExpiryInterval(60))
        .unwrap();
    let (peer, old_task) = super::will_lifecycle::open(&shared, connect.clone()).await;
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, paused) = std::sync::mpsc::channel();
    *sessions.save.lock().unwrap() = Some(Pause {
        entered,
        release: paused,
    });
    drop(peer);
    tokio::time::timeout(Duration::from_secs(1), waiting)
        .await
        .unwrap()
        .unwrap();
    let visible = shared.registry.get("finalizing").is_some();
    let mut reconnect = Box::pin(super::will_lifecycle::open(&shared, connect));
    let early = tokio::time::timeout(Duration::from_millis(30), &mut reconnect)
        .await
        .ok();
    release.send(()).unwrap();
    old_task.await.unwrap();
    let (peer, task) = match early {
        Some(connection) => connection,
        None => reconnect.await,
    };
    let expiry = shared
        .sessions
        .load_session("finalizing")
        .unwrap()
        .unwrap()
        .expiry_at;
    drop(peer);
    task.await.unwrap();
    assert!(
        visible,
        "predecessor disappeared before its final storage write"
    );
    assert!(
        expiry.is_none(),
        "old cleanup overwrote the replacement's active state"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expiry_rechecks_a_session_replaced_after_the_scan() {
    let sessions = Arc::new(PausedSessions::default());
    sessions
        .inner
        .save_session(
            &StoredSession::new("replacement", false)
                .principal("anonymous")
                .expiry_at(Some(Instant::now() - Duration::from_secs(1))),
        )
        .unwrap();
    let shared = Arc::new(
        BrokerShared::builder(BrokerConfig::default())
            .router(Arc::new(mqtt_router::Router::new(
                RouterStrategy::RoundRobin,
            )))
            .sessions(sessions.clone())
            .build()
            .unwrap(),
    );
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, paused) = std::sync::mpsc::channel();
    *sessions.scan.lock().unwrap() = Some(Pause {
        entered,
        release: paused,
    });
    let sweep_shared = shared.clone();
    let sweep =
        tokio::task::spawn(async move { sweep_once(&sweep_shared, Instant::now()).await.unwrap() });
    waiting.await.unwrap();
    let mut connect = Connect::new(ProtocolVersion::V5, "replacement");
    connect
        .props
        .insert(Property::SessionExpiryInterval(60))
        .unwrap();
    let (peer, task) = super::will_lifecycle::open(&shared, connect).await;
    let fresh = Publish::new(
        mqtt_proto::TopicName::new("replacement/new").unwrap(),
        Bytes::from_static(b"fresh"),
        QoS::AtLeastOnce,
    )
    .packet_id(Some(mqtt_proto::PacketId(7)));
    shared.messages.put_outbound("replacement", &fresh).unwrap();
    release.send(()).unwrap();
    let counts = sweep.await.unwrap();
    let stored = shared.sessions.load_session("replacement").unwrap();
    let messages = shared.messages.list_outbound("replacement").unwrap();
    drop(peer);
    task.await.unwrap();
    assert!(
        stored.is_some(),
        "stale expiry scan deleted the new session"
    );
    assert_eq!(
        messages.len(),
        1,
        "stale expiry scan deleted the new exchange"
    );
    assert_eq!(counts.sessions, 0);
}

#[tokio::test]
async fn expiry_defers_while_admission_owns_the_client_id() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    shared
        .sessions
        .save_session(
            &StoredSession::new("admitting", false)
                .expiry_at(Some(Instant::now() - Duration::from_secs(1))),
        )
        .unwrap();
    let lease = shared.registry.admission("admitting").await;
    let counts = sweep_once(&shared, Instant::now()).await.unwrap();
    assert!(shared.sessions.load_session("admitting").unwrap().is_some());
    assert_eq!(counts.sessions, 0);
    drop(lease);
    assert_eq!(
        sweep_once(&shared, Instant::now()).await.unwrap().sessions,
        1
    );
}
