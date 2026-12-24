use super::*;

#[tokio::test]
async fn live_notification_requires_current_boot_and_principal_even_if_instance_matches() {
    use crate::actor::will::{commit::boot, dispatch::dispatch_once};
    use crate::store_redb::notifications::{Notification, NotificationKind, NotificationLimits};

    let db = Database::new();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let handle =
        crate::registry::ConnectionHandle::new(tx, "alice".into(), false).with_generation(7);
    let limits = NotificationLimits {
        max_entries: 1,
        max_bytes: 4096,
        drop_old: false,
    };
    // Reuse the instance number across boots to isolate the persisted boot check.
    let enqueue =
        |shared: &BrokerShared, principal: &str, version: u64, instance: u64, boot: u64| {
            let notification = Notification {
                client_id: "receiver".into(),
                principal: principal.into(),
                generation: 7,
                version,
                kind: NotificationKind::Live {
                    boot,
                    instance,
                    message: mqtt_proto::Message::new(
                        mqtt_proto::TopicName::new("state/test").unwrap(),
                        bytes::Bytes::new(),
                        QoS::AtMostOnce,
                    ),
                    expiry: None,
                },
            };
            shared
                .recovery_db()
                .unwrap()
                .put_notification(&notification, limits)
                .unwrap()
        };
    {
        let first = db.broker();
        assert!(enqueue(
            &first,
            "alice",
            1,
            handle.instance_id,
            boot(&first).await.unwrap()
        ));
    }
    let shared = db.broker();
    shared.registry.register("receiver", handle.clone());
    let store = shared.recovery_db().unwrap();
    assert_eq!(store.notification_batch(None, 1).unwrap().len(), 1);
    dispatch_once(&shared, &mut None).await.unwrap();
    assert!(rx.try_recv().is_err());
    assert!(enqueue(
        &shared,
        "bob",
        2,
        handle.instance_id,
        boot(&shared).await.unwrap()
    ));
    dispatch_once(&shared, &mut None).await.unwrap();
    assert!(rx.try_recv().is_err());
    assert!(enqueue(
        &shared,
        "alice",
        3,
        handle.instance_id,
        boot(&shared).await.unwrap()
    ));
    dispatch_once(&shared, &mut None).await.unwrap();
    assert!(matches!(
        rx.try_recv(),
        Ok(crate::registry::ConnCmd::Deliver(_))
    ));
    assert!(store.notification_batch(None, 1).unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn reconnect_cannot_cancel_a_replacement_will() {
    let db = Database::new();
    db.schedule().await;
    let shared = db.broker();
    recover(&shared).await.unwrap();
    let mut replacement = shared.sessions.list_wills().unwrap().pop().unwrap();
    replacement.id += 100;
    shared.sessions.save_will(&replacement).unwrap();
    crate::actor::will::resolve_pending_will(&shared, "will-owner", true)
        .await
        .unwrap();
    assert!(
        shared
            .recovery_db()
            .unwrap()
            .has_will(&replacement)
            .unwrap()
    );
}

#[tokio::test]
async fn resumed_session_keeps_generation_when_new_expiry_is_zero() {
    let db = Database::new();
    let shared = db.broker();
    let mut stored = StoredSession::new("will-owner", false).principal("anonymous");
    stored.generation = 77;
    stored.expiry_at = Some(Instant::now() + Duration::from_secs(60));
    shared.sessions.save_session(&stored).unwrap();
    let (mut peer, task) = open(&shared, request(false, 0, None)).await;
    assert_eq!(shared.registry.get("will-owner").unwrap().generation, 77);
    assert!(
        shared
            .sessions
            .load_session("will-owner")
            .unwrap()
            .unwrap()
            .expiry_at
            .is_none()
    );
    peer.send(Packet::Disconnect(Disconnect {
        reason: ReasonCode::Success,
        props: Properties::new(),
    }))
    .await
    .unwrap();
    task.await.unwrap();
    assert!(
        shared
            .sessions
            .load_session("will-owner")
            .unwrap()
            .is_none()
    );
}
