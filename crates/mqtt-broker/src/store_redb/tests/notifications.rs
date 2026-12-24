use super::*;
use crate::store_redb::notifications::{Notification, NotificationKind, NotificationLimits};
use crate::store_redb::will_commit::{Admission, WillCommit, WillTarget};
mod atomicity;
mod budgets;
mod ownership;

#[test]
fn failed_ack_keeps_notification_and_budget_after_reopen() -> TestResult {
    let faults = Faults::new();
    let db = store(&faults)?;
    let n = Notification {
        client_id: "client".into(),
        principal: "alice".into(),
        generation: 1,
        version: 1,
        kind: NotificationKind::Durable,
    };
    db.put_notification(
        &n,
        NotificationLimits {
            max_entries: 1,
            max_bytes: 4096,
            drop_old: false,
        },
    )?;
    let rows = db.notification_batch(None, 128)?;
    let budget = db.read(METADATA, "notifications_usage".into())?;
    faults.disk_full();
    assert!(db.ack_notification(&rows[0].0, 1, 1).is_err());
    drop(db);
    faults.recover();
    let db = store(&faults)?;
    assert_eq!(db.notification_batch(None, 128)?.len(), 1);
    assert_eq!(db.read(METADATA, "notifications_usage".into())?, budget);
    assert!(db.ack_notification(&rows[0].0, 1, 1)?);
    db.write(NOTIFICATIONS, "broken".into(), Some(vec![0xff]))?;
    assert!(db.notification_batch(None, 128).is_err());
    Ok(())
}

#[test]
fn clearing_owned_queue_also_releases_its_wakeup_budget() -> TestResult {
    let faults = Faults::new();
    let db = store(&faults)?;
    let mut session = StoredSession::new("client", false).principal("alice");
    session.generation = 1;
    db.save_owned_session(&session, true)?;
    let n = Notification {
        client_id: "client".into(),
        principal: "alice".into(),
        generation: 1,
        version: 1,
        kind: NotificationKind::Durable,
    };
    let limits = NotificationLimits {
        max_entries: 1,
        max_bytes: 4096,
        drop_old: false,
    };
    db.put_notification(&n, limits)?;
    let messages = RedbMessageStore { store: db.clone() };
    messages.clear_offline("client")?;
    assert!(db.notification_batch(None, 128)?.is_empty());
    assert!(db.put_notification(&n, limits)?);
    assert!(db.destroy_session("client", 1)?);
    assert!(db.notification_batch(None, 128)?.is_empty());
    Ok(())
}

#[test]
fn durable_wakeups_merge_and_old_versions_cannot_ack_new_work() -> TestResult {
    let faults = Faults::new();
    let db = store(&faults)?;
    let limits = NotificationLimits {
        max_entries: 1,
        max_bytes: 4096,
        drop_old: false,
    };
    let mut notification = Notification {
        client_id: "client".into(),
        principal: "alice".into(),
        generation: 1,
        version: 1,
        kind: NotificationKind::Durable,
    };
    assert!(db.put_notification(&notification, limits)?);
    notification.version = 2;
    assert!(db.put_notification(&notification, limits)?);
    let rows = db.notification_batch(None, 128)?;
    assert_eq!(rows.len(), 1);
    assert!(!db.ack_notification(&rows[0].0, 1, 1)?);
    let messages = RedbMessageStore { store: db.clone() };
    let msg = Message::new(TopicName::new("will/test")?, Bytes::new(), QoS::AtLeastOnce);
    messages.enqueue_offline(
        "client",
        &msg,
        None,
        OfflineLimits {
            max_entries: 1,
            max_bytes: 4096,
            drop_old: false,
        },
    )?;
    assert!(!db.ack_notification(&rows[0].0, 1, 2)?);
    messages.clear_offline("client")?;
    assert!(db.ack_notification(&rows[0].0, 1, 2)?);
    assert!(db.notification_batch(None, 128)?.is_empty());
    Ok(())
}

#[test]
fn live_claim_is_once_and_failed_drop_old_does_not_evict() -> TestResult {
    let faults = Faults::new();
    let db = store(&faults)?;
    let limits = NotificationLimits {
        max_entries: 2,
        max_bytes: 4096,
        drop_old: false,
    };
    let n = Notification {
        client_id: "client".into(),
        principal: "alice".into(),
        generation: 1,
        version: 1,
        kind: NotificationKind::Live {
            boot: 2,
            instance: 3,
            message: Message::new(TopicName::new("will/test")?, Bytes::new(), QoS::AtMostOnce),
            expiry: None,
        },
    };
    assert!(db.put_notification(&n, limits)?);
    let key = db.notification_batch(None, 128)?[0].0.clone();
    assert_eq!(db.claim_live(&key)?.ok_or("missing")?.client_id, "client");
    assert!(db.claim_live(&key)?.is_none());
    let mut d = n.clone();
    d.kind = NotificationKind::Durable;
    assert!(db.put_notification(&d, limits)?);
    assert!(db.put_notification(&n, limits)?);
    d.client_id = "other".into();
    assert!(!db.put_notification(
        &d,
        NotificationLimits {
            max_entries: 1,
            drop_old: true,
            ..limits
        }
    )?);
    assert_eq!(db.notification_batch(None, 128)?.len(), 2);
    Ok(())
}

#[test]
fn refused_notification_preserves_existing_record_and_budget() -> TestResult {
    let faults = Faults::new();
    let db = store(&faults)?;
    let limits = NotificationLimits {
        max_entries: 1,
        max_bytes: 4096,
        drop_old: false,
    };
    let mut n = Notification {
        client_id: "one".into(),
        principal: "alice".into(),
        generation: 1,
        version: 1,
        kind: NotificationKind::Durable,
    };
    assert!(db.put_notification(&n, limits)?);
    n.client_id = "two".into();
    assert!(!db.put_notification(&n, limits)?);
    let rows = db.notification_batch(None, 128)?;
    assert_eq!(rows[0].1.client_id, "one");
    assert!(db.ack_notification(&rows[0].0, 1, 1)?);
    assert!(db.put_notification(&n, limits)?);
    Ok(())
}
