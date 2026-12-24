use super::*;

fn durable(client: &str) -> Notification {
    Notification {
        client_id: client.into(),
        principal: "alice".into(),
        generation: 1,
        version: 1,
        kind: NotificationKind::Durable,
    }
}

#[test]
fn byte_budget_rejects_without_entry_pressure_and_releases_after_ack() -> TestResult {
    let db = store(&Faults::new())?;
    // Three-byte client ID: 28-byte key plus 33-byte durable record.
    let limits = NotificationLimits {
        max_entries: 8,
        max_bytes: 61,
        drop_old: false,
    };
    assert!(!db.put_notification(
        &durable("one"),
        NotificationLimits {
            max_bytes: 60,
            ..limits
        }
    )?);
    assert!(db.notification_batch(None, 128)?.is_empty());
    assert!(db.put_notification(&durable("one"), limits)?);
    let budget = db.read(METADATA, "notifications_usage".into())?;
    assert!(!db.put_notification(&durable("two"), limits)?);
    assert_eq!(db.read(METADATA, "notifications_usage".into())?, budget);
    let rows = db.notification_batch(None, 128)?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.client_id, "one");
    assert!(db.ack_notification(&rows[0].0, 1, 1)?);
    assert!(db.put_notification(&durable("two"), limits)?);
    Ok(())
}

#[test]
fn successful_drop_old_preserves_durable_wakeup_and_releases_all_budget() -> TestResult {
    let db = store(&Faults::new())?;
    let limits = NotificationLimits {
        max_entries: 2,
        max_bytes: 4096,
        drop_old: true,
    };
    let mut live = durable("one");
    live.kind = NotificationKind::Live {
        boot: 2,
        instance: 3,
        message: Message::new(TopicName::new("will/test")?, Bytes::new(), QoS::AtMostOnce),
        expiry: None,
    };
    assert!(db.put_notification(&durable("one"), limits)?);
    assert!(db.put_notification(&live, limits)?);
    let old_key = db
        .notification_batch(None, 128)?
        .into_iter()
        .find(|(_, n)| matches!(n.kind, NotificationKind::Live { .. }))
        .ok_or("missing live notification")?
        .0;
    live.version = 2;
    assert!(db.put_notification(&live, limits)?);
    assert!(db.claim_live(&old_key)?.is_none());
    let rows = db.notification_batch(None, 128)?;
    assert_eq!(rows.len(), 2);
    for (key, notification) in rows {
        match notification.kind {
            NotificationKind::Durable => assert!(db.ack_notification(&key, 1, 1)?),
            NotificationKind::Live { .. } => {
                assert_eq!(notification.version, 2);
                assert!(db.claim_live(&key)?.is_some());
            }
        }
    }
    assert!(db.notification_batch(None, 128)?.is_empty());
    assert_eq!(
        db.read(METADATA, "notifications_usage".into())?,
        Some(vec![0; 16])
    );
    assert!(db.put_notification(
        &durable("one"),
        NotificationLimits {
            max_entries: 1,
            max_bytes: 61,
            drop_old: false,
        }
    )?);
    Ok(())
}
