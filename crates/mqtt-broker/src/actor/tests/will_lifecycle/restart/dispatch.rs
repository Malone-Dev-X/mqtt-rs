use super::*;
use crate::store_redb::notifications::{Notification, NotificationKind, NotificationLimits};

#[tokio::test]
async fn uncertain_save_is_resolved_by_will_identity_before_fallback() {
    let db = Database::new();
    let shared = db.broker();
    let record = crate::StoredWill {
        id: 17,
        identity: crate::Identity {
            client_id: "owner".into(),
            principal: "alice".into(),
            groups: Vec::new(),
        },
        message: mqtt_proto::Message::new(
            mqtt_proto::TopicName::new("state/test").unwrap(),
            bytes::Bytes::new(),
            QoS::AtLeastOnce,
        ),
        deadline: std::time::Instant::now(),
    };
    shared.sessions.save_will(&record).unwrap();
    assert!(
        crate::actor::will::commit::saved(&shared, &record)
            .await
            .unwrap()
    );
    let mut old = record.clone();
    old.id = 16;
    assert!(
        crate::actor::will::commit::saved(&shared, &old)
            .await
            .is_err()
    );
    shared.sessions.delete_will("owner").unwrap();
    assert!(
        !crate::actor::will::commit::saved(&shared, &record)
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn expired_live_notification_is_claimed_without_delivery() {
    let db = Database::new();
    let shared = db.broker();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let handle =
        crate::registry::ConnectionHandle::new(tx, "alice".into(), false).with_generation(7);
    shared.registry.register("receiver", handle.clone());
    let store = shared.recovery_db().unwrap();
    store
        .put_notification(
            &Notification {
                client_id: "receiver".into(),
                principal: "alice".into(),
                generation: 7,
                version: 1,
                kind: NotificationKind::Live {
                    boot: crate::actor::will::commit::boot(&shared).await.unwrap(),
                    instance: handle.instance_id,
                    message: mqtt_proto::Message::new(
                        mqtt_proto::TopicName::new("state/test").unwrap(),
                        bytes::Bytes::new(),
                        QoS::AtMostOnce,
                    ),
                    expiry: Some(std::time::Instant::now()),
                },
            },
            NotificationLimits {
                max_entries: 8,
                max_bytes: 4096,
                drop_old: false,
            },
        )
        .unwrap();
    crate::actor::will::dispatch::dispatch_once(&shared, &mut None)
        .await
        .unwrap();
    assert!(rx.try_recv().is_err());
    assert!(store.notification_batch(None, 128).unwrap().is_empty());
}

#[tokio::test]
async fn dispatcher_delivers_live_only_to_the_captured_connection() {
    let db = Database::new();
    let shared = db.broker();
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let handle =
        crate::registry::ConnectionHandle::new(tx, "alice".into(), false).with_generation(7);
    shared.registry.register("receiver", handle.clone());
    let store = shared.recovery_db().unwrap();
    let limits = NotificationLimits {
        max_entries: 1024,
        max_bytes: 1024 * 1024,
        drop_old: false,
    };
    let mut n = Notification {
        client_id: "receiver".into(),
        principal: "alice".into(),
        generation: 7,
        version: 1,
        kind: NotificationKind::Live {
            boot: crate::actor::will::commit::boot(&shared).await.unwrap(),
            instance: handle.instance_id,
            message: mqtt_proto::Message::new(
                mqtt_proto::TopicName::new("state/test").unwrap(),
                bytes::Bytes::new(),
                QoS::AtMostOnce,
            ),
            expiry: None,
        },
    };
    store.put_notification(&n, limits).unwrap();
    let mut cursor = None;
    crate::actor::will::dispatch::dispatch_once(&shared, &mut cursor)
        .await
        .unwrap();
    assert!(matches!(
        rx.try_recv(),
        Ok(crate::registry::ConnCmd::Deliver(_))
    ));
    n.version = 2;
    store.put_notification(&n, limits).unwrap();
    let (tx, mut replacement) = tokio::sync::mpsc::channel(4);
    shared.registry.register(
        "receiver",
        crate::registry::ConnectionHandle::new(tx, "alice".into(), false).with_generation(7),
    );
    cursor = None;
    crate::actor::will::dispatch::dispatch_once(&shared, &mut cursor)
        .await
        .unwrap();
    assert!(replacement.try_recv().is_err());
    assert!(store.notification_batch(None, 128).unwrap().is_empty());
}

#[tokio::test]
async fn reopened_store_restores_durable_wakeup_through_replay_and_ack() {
    use crate::actor::will::dispatch::{ack_hint, dispatch_once};
    use crate::actor::will::recover;
    use crate::store_redb::notifications::{Notification, NotificationKind, NotificationLimits};

    let db = Database::new();
    let shared = db.broker();
    let mut session = StoredSession::new("receiver", false).principal("alice");
    session.generation = 7;
    shared.sessions.save_session(&session).unwrap();
    shared.router.subscribe_with_generation(
        mqtt_router::SubscribeEntry {
            client_id: "receiver".into(),
            filter: mqtt_proto::TopicFilter::new("state/test").unwrap(),
            options: mqtt_proto::SubscribeOptions::new(QoS::AtLeastOnce),
            shared_group: None,
        },
        7,
    );
    let message = mqtt_proto::Message::new(
        mqtt_proto::TopicName::new("state/test").unwrap(),
        Bytes::from_static(b"gone"),
        QoS::AtLeastOnce,
    );
    shared
        .messages
        .enqueue_offline(
            "receiver",
            &message,
            None,
            crate::store::OfflineLimits {
                max_entries: 8,
                max_bytes: 4096,
                drop_old: false,
            },
        )
        .unwrap();
    let limits = NotificationLimits {
        max_entries: 8,
        max_bytes: 4096,
        drop_old: false,
    };
    let notification = Notification {
        client_id: "receiver".into(),
        principal: "alice".into(),
        generation: 7,
        version: 1,
        kind: NotificationKind::Durable,
    };
    shared
        .recovery_db()
        .unwrap()
        .put_notification(&notification, limits)
        .unwrap();
    let rows = shared
        .recovery_db()
        .unwrap()
        .notification_batch(None, 1)
        .unwrap();
    let key = rows.into_iter().next().map(|(k, _)| k).unwrap();
    drop(shared);

    // Reopen the store, restore the actor, then replay through the same session generation.
    let shared = db.broker();
    recover(&shared).await.unwrap();
    let store = shared.recovery_db().unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let handle =
        crate::registry::ConnectionHandle::new(tx, "alice".into(), true).with_generation(7);
    shared.registry.register("receiver", handle);
    dispatch_once(&shared, &mut None).await.unwrap();
    assert!(matches!(
        rx.try_recv(),
        Ok(crate::registry::ConnCmd::ReplayWill { .. })
    ));
    let entry = shared.messages.next_offline("receiver").unwrap().unwrap();
    shared
        .messages
        .promote_offline("receiver", entry.sequence, None)
        .unwrap();
    let mut hint = Some((key, notification.generation, notification.version));
    ack_hint(&shared, &mut hint).await;
    assert!(hint.is_none());
    assert!(store.notification_batch(None, 128).unwrap().is_empty());
}

#[tokio::test]
async fn offline_first_batch_does_not_starve_later_live_notification() {
    let db = Database::new();
    let shared = db.broker();
    let store = shared.recovery_db().unwrap();
    let limits = NotificationLimits {
        max_entries: 1024,
        max_bytes: 1024 * 1024,
        drop_old: false,
    };
    for i in 0..128 {
        let id = format!("offline-{i:03}");
        let mut session = StoredSession::new(&id, false).principal("alice");
        session.generation = 7;
        shared.sessions.save_session(&session).unwrap();
        shared
            .messages
            .enqueue_offline(
                &id,
                &mqtt_proto::Message::new(
                    mqtt_proto::TopicName::new("state/test").unwrap(),
                    bytes::Bytes::new(),
                    QoS::AtLeastOnce,
                ),
                None,
                crate::store::OfflineLimits {
                    max_entries: 8,
                    max_bytes: 4096,
                    drop_old: false,
                },
            )
            .unwrap();
        store
            .put_notification(
                &Notification {
                    client_id: id,
                    principal: "alice".into(),
                    generation: 7,
                    version: i + 1,
                    kind: NotificationKind::Durable,
                },
                limits,
            )
            .unwrap();
    }
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let handle =
        crate::registry::ConnectionHandle::new(tx, "alice".into(), false).with_generation(7);
    shared.registry.register("live", handle.clone());
    store
        .put_notification(
            &Notification {
                client_id: "live".into(),
                principal: "alice".into(),
                generation: 7,
                version: 999,
                kind: NotificationKind::Live {
                    boot: crate::actor::will::commit::boot(&shared).await.unwrap(),
                    instance: handle.instance_id,
                    message: mqtt_proto::Message::new(
                        mqtt_proto::TopicName::new("state/test").unwrap(),
                        bytes::Bytes::new(),
                        QoS::AtMostOnce,
                    ),
                    expiry: None,
                },
            },
            limits,
        )
        .unwrap();
    let mut cursor = None;
    crate::actor::will::dispatch::dispatch_once(&shared, &mut cursor)
        .await
        .unwrap();
    assert!(rx.try_recv().is_err());
    crate::actor::will::dispatch::dispatch_once(&shared, &mut cursor)
        .await
        .unwrap();
    assert!(matches!(
        rx.try_recv(),
        Ok(crate::registry::ConnCmd::Deliver(_))
    ));
}
