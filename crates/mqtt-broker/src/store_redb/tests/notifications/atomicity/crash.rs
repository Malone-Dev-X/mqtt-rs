use super::*;
use std::process::Command;

#[test]
fn runtime_outbox_survives_process_exit_on_both_sides_of_commit() -> TestResult {
    const PATH: &str = "MQTT_TEST_RUNTIME_OUTBOX_DB";
    let record = record()?;
    let queues = OfflineLimits {
        max_entries: 8,
        max_bytes: 4096,
        drop_old: false,
    };
    let notify = NotificationLimits {
        max_entries: 8,
        max_bytes: 4096,
        drop_old: false,
    };
    if let Some(path) = std::env::var_os(PATH) {
        let db = RedbStore::open(Path::new(&path))?;
        let targets = targets(&db, &record)?;
        if std::env::var_os("MQTT_TEST_RUNTIME_OUTBOX_COMMIT").is_none() {
            let tx = db.db.begin_write()?;
            assert!(matches!(
                RedbStore::stage_runtime_will(&tx, &record, &targets, None, queues, notify)?,
                WillCommit::Committed(_)
            ));
            std::process::exit(41);
        }
        assert!(matches!(
            db.commit_will(&record, &targets, None, queues, notify)?,
            WillCommit::Committed(_)
        ));
        std::process::exit(42);
    }
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let path =
        std::env::temp_dir().join(format!("outbox-crash-{}-{unique}.redb", std::process::id()));
    open_redb_stores(&path)?.0.save_will(&record)?;
    for committed in [false, true] {
        let mut child = Command::new(std::env::current_exe()?);
        child
            .arg("runtime_outbox_survives_process_exit_on_both_sides_of_commit")
            .env(PATH, &path)
            .env_remove("MQTT_TEST_RUNTIME_OUTBOX_COMMIT");
        if committed {
            child.env("MQTT_TEST_RUNTIME_OUTBOX_COMMIT", "1");
        }
        let output = child.output()?;
        assert_eq!(
            output.status.code(),
            Some(if committed { 42 } else { 41 }),
            "{output:?}"
        );
        let db = RedbStore::open(&path)?;
        assert_eq!(db.has_will(&record)?, !committed);
        assert_eq!(
            db.notification_batch(None, 128)?.len(),
            if committed { 2 } else { 0 }
        );
        assert_eq!(
            db.stores().2.get(&record.message.topic)?.is_some(),
            committed
        );
        for id in ["first", "second"] {
            assert_eq!(db.stores().1.next_offline(id)?.is_some(), committed);
        }
        if committed {
            assert!(matches!(
                db.commit_will(&record, &[], None, queues, notify)?,
                WillCommit::Missing
            ));
        }
    }
    std::fs::remove_file(path)?;
    Ok(())
}

#[test]
fn live_claim_removal_without_commit_keeps_the_notification() -> TestResult {
    const PATH: &str = "MQTT_TEST_LIVE_CLAIM_PRE_COMMIT_DB";
    let limits = NotificationLimits {
        max_entries: 8,
        max_bytes: 4096,
        drop_old: false,
    };
    let message = Message::new(
        TopicName::new("will/claim")?,
        bytes::Bytes::new(),
        QoS::AtMostOnce,
    );
    let live = Notification {
        client_id: "receiver".into(),
        principal: "alice".into(),
        generation: 1,
        version: 3,
        kind: NotificationKind::Live {
            boot: 1,
            instance: 1,
            message,
            expiry: None,
        },
    };
    if let Some(path) = std::env::var_os(PATH) {
        let db = RedbStore::open(Path::new(&path))?;
        // The claim removes the record in a write transaction but exits before committing.
        let transaction = db.db.begin_write()?;
        crate::store_redb::notifications::admission::remove(&transaction, &live.key())?;
        std::process::exit(43);
    }
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let path =
        std::env::temp_dir().join(format!("outbox-claim-{}-{unique}.redb", std::process::id()));
    {
        let db = RedbStore::open(&path)?;
        db.put_notification(&live, limits)?;
    }
    let mut child = Command::new(std::env::current_exe()?);
    child
        .arg("live_claim_removal_without_commit_keeps_the_notification")
        .env(PATH, &path);
    assert_eq!(
        child.output()?.status.code(),
        Some(43),
        "child must exit before committing the claim"
    );
    // The uncommitted removal is rolled back on reopen, so the notification is still claimable.
    let db = RedbStore::open(&path)?;
    assert!(db.claim_live(&live.key())?.is_some());
    assert!(db.notification_batch(None, 128)?.is_empty());
    std::fs::remove_file(path)?;
    Ok(())
}
