use super::*;
use crate::registry::{ConnCmd, ConnectionHandle};
use crate::store_redb::notifications::{Notification, NotificationKind, NotificationLimits};

#[tokio::test]
async fn full_channel_keeps_durable_wakeup_but_consumes_live_claim_once() {
    let db = Database::new();
    let shared = db.broker();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let handle = ConnectionHandle::new(tx.clone(), "alice".into(), true).with_generation(7);
    shared.registry.register("receiver", handle.clone());
    tx.try_send(ConnCmd::ReplayStored).unwrap();
    let mut session = StoredSession::new("receiver", false).principal("alice");
    session.generation = 7;
    shared.sessions.save_session(&session).unwrap();
    let message = mqtt_proto::Message::new(
        TopicName::new("state/test").unwrap(),
        Bytes::new(),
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
    let store = shared.recovery_db().unwrap();
    let limits = NotificationLimits {
        max_entries: 8,
        max_bytes: 4096,
        drop_old: false,
    };
    let mut n = Notification {
        client_id: "receiver".into(),
        principal: "alice".into(),
        generation: 7,
        version: 1,
        kind: NotificationKind::Durable,
    };
    store.put_notification(&n, limits).unwrap();
    crate::actor::will::dispatch::dispatch_once(&shared, &mut None)
        .await
        .unwrap();
    assert_eq!(store.notification_batch(None, 128).unwrap().len(), 1);
    n.version = 2;
    n.kind = NotificationKind::Live {
        boot: crate::actor::will::commit::boot(&shared).await.unwrap(),
        instance: handle.instance_id,
        message,
        expiry: None,
    };
    store.put_notification(&n, limits).unwrap();
    crate::actor::will::dispatch::dispatch_once(&shared, &mut None)
        .await
        .unwrap();
    assert_eq!(store.notification_batch(None, 128).unwrap().len(), 1);
    assert!(matches!(rx.try_recv(), Ok(ConnCmd::ReplayStored)));
    crate::actor::will::dispatch::dispatch_once(&shared, &mut None)
        .await
        .unwrap();
    assert!(matches!(rx.try_recv(), Ok(ConnCmd::ReplayWill { .. })));
    assert!(rx.try_recv().is_err());
    assert!(shared.messages.next_offline("receiver").unwrap().is_some());
}

#[tokio::test]
async fn dispatcher_uses_weak_broker_ownership_and_stops_on_shutdown() {
    let db = Database::new();
    let shared = db.broker();
    crate::actor::will::recover(&shared).await.unwrap();
    tokio::task::yield_now().await;
    shared.request_shutdown();
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    super::super::quiesce(&shared).await;
    let weak = Arc::downgrade(&shared);
    drop(shared);
    assert!(weak.upgrade().is_none());
}

#[tokio::test]
async fn dispatcher_stops_on_shutdown_while_broker_remains_alive() {
    use crate::actor::will::commit::boot;
    use crate::actor::will::dispatch::dispatch_once;
    use crate::actor::will::recover;
    use crate::store_redb::notifications::{Notification, NotificationKind, NotificationLimits};

    let db = Database::new();
    let shared = db.broker();
    recover(&shared).await.unwrap();
    let store = shared.recovery_db().unwrap();
    let limits = NotificationLimits {
        max_entries: 8,
        max_bytes: 4096,
        drop_old: false,
    };
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let handle =
        crate::registry::ConnectionHandle::new(tx, "alice".into(), false).with_generation(7);
    shared.registry.register("receiver", handle.clone());
    let live = |version: u64, boot: u64| Notification {
        client_id: "receiver".into(),
        principal: "alice".into(),
        generation: 7,
        version,
        kind: NotificationKind::Live {
            boot,
            instance: handle.instance_id,
            message: mqtt_proto::Message::new(
                TopicName::new("state/test").unwrap(),
                Bytes::new(),
                QoS::AtMostOnce,
            ),
            expiry: None,
        },
    };
    store
        .put_notification(&live(1, boot(&shared).await.unwrap()), limits)
        .unwrap();
    dispatch_once(&shared, &mut None).await.unwrap();
    assert!(matches!(
        rx.try_recv(),
        Ok(crate::registry::ConnCmd::Deliver(_))
    ));

    // Stop the dispatcher while the broker stays alive; it must no longer claim work.
    shared.request_shutdown();
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    store
        .put_notification(&live(2, boot(&shared).await.unwrap()), limits)
        .unwrap();
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let mut drained = Vec::new();
    while let Ok(cmd) = rx.try_recv() {
        drained.push(cmd);
    }
    assert!(
        !drained
            .iter()
            .any(|cmd| matches!(cmd, crate::registry::ConnCmd::Deliver(_)))
    );
    let rows = store.notification_batch(None, 128).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.version, 2);
}

#[tokio::test]
async fn outbox_live_claims_are_consumed_once_when_delivery_is_refused() {
    use crate::actor::will::commit::boot;
    use crate::actor::will::dispatch::dispatch_once;
    use crate::registry::DeliveryRefusal;
    use crate::store_redb::notifications::{Notification, NotificationKind, NotificationLimits};

    let db = Database::new();
    let shared = db.broker();
    let store = shared.recovery_db().unwrap();
    let limits = NotificationLimits {
        max_entries: 8,
        max_bytes: 4096,
        drop_old: false,
    };
    let publish = || crate::deliver::RoutedPublish {
        options: SubscribeOptions::new(QoS::AtMostOnce),
        msg: mqtt_proto::Message::new(
            TopicName::new("state/test").unwrap(),
            Bytes::new(),
            QoS::AtMostOnce,
        ),
        client_id: "receiver".into(),
        sub_ids: Vec::new(),
        is_retained_delivery: false,
    };
    // Closed: the command channel is gone, so admission is refused before the connection.
    let (closed_tx, closed_rx) = tokio::sync::mpsc::channel(4);
    let closed_handle =
        crate::registry::ConnectionHandle::new(closed_tx, "alice".into(), false).with_generation(7);
    drop(closed_rx);
    assert!(matches!(
        closed_handle.try_deliver_until(publish(), None),
        Err(DeliveryRefusal::Closed)
    ));
    // ByteLimit: a zero admission budget rejects the publication.
    let (tx, _rx) = tokio::sync::mpsc::channel(4);
    let limited_handle = crate::registry::ConnectionHandle::new(tx, "alice".into(), false)
        .with_generation(7)
        .with_delivery_byte_limit(0);
    assert!(matches!(
        limited_handle.try_deliver_until(publish(), None),
        Err(DeliveryRefusal::ByteLimit)
    ));
    // A live notification is claimed once even when its delivery refuses; it is not requeued.
    let instance = limited_handle.instance_id;
    shared.registry.register("receiver", limited_handle);
    store
        .put_notification(
            &Notification {
                client_id: "receiver".into(),
                principal: "alice".into(),
                generation: 7,
                version: 1,
                kind: NotificationKind::Live {
                    boot: boot(&shared).await.unwrap(),
                    instance,
                    message: publish().msg.clone(),
                    expiry: None,
                },
            },
            limits,
        )
        .unwrap();
    dispatch_once(&shared, &mut None).await.unwrap();
    assert!(store.notification_batch(None, 128).unwrap().is_empty());
}
