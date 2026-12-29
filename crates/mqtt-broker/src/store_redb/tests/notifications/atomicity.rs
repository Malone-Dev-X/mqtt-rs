use super::*;
mod crash;

fn record() -> Result<crate::StoredWill, Box<dyn std::error::Error>> {
    Ok(crate::StoredWill {
        id: 42,
        identity: crate::Identity {
            client_id: "owner".into(),
            principal: "alice".into(),
            groups: Vec::new(),
        },
        message: Message::new(
            TopicName::new("will/test")?,
            Bytes::from_static(b"gone"),
            QoS::AtLeastOnce,
        )
        .retain(true),
        deadline: std::time::Instant::now(),
    })
}

fn targets(
    db: &RedbStore,
    record: &crate::StoredWill,
) -> Result<Vec<WillTarget>, Box<dyn std::error::Error>> {
    let mut result = Vec::new();
    for id in &["first", "second"] {
        let mut session = StoredSession::new(*id, false).principal("alice");
        session.generation = 7;
        db.save_owned_session(&session, true)?;
        result.push(WillTarget {
            notification: Notification {
                client_id: (*id).into(),
                principal: "alice".into(),
                generation: 7,
                version: 0,
                kind: NotificationKind::Durable,
            },
            message: record.message.clone(),
        });
    }
    Ok(result)
}

#[test]
fn failed_runtime_commit_preserves_will_queues_notifications_and_budget() -> TestResult {
    for mode in 0..3 {
        let faults = Faults::new();
        let db = store(&faults)?;
        let record = record()?;
        let targets = targets(&db, &record)?;
        db.stores().0.save_will(&record)?;
        let queues = OfflineLimits {
            max_entries: 8,
            max_bytes: 4096,
            drop_old: true,
        };
        let notify = NotificationLimits {
            max_entries: 8,
            max_bytes: 4096,
            drop_old: true,
        };
        match mode {
            0 => faults.disk_full(),
            1 => faults.sync_failure(),
            _ => faults.read_failure(),
        }
        assert!(
            db.commit_will(&record, &targets, None, queues, notify)
                .is_err()
        );
        drop(db);
        faults.recover();
        let db = store(&faults)?;
        if db.has_will(&record)? {
            assert!(db.notification_batch(None, 128)?.is_empty());
            assert!(db.read(METADATA, "notifications_usage".into())?.is_none());
            assert!(db.read(METADATA, "generation".into())?.is_none());
            assert!(db.stores().2.get(&record.message.topic)?.is_none());
            for t in &targets {
                assert!(
                    db.stores()
                        .1
                        .next_offline(&t.notification.client_id)?
                        .is_none()
                );
            }
            assert!(matches!(
                db.commit_will(&record, &targets, None, queues, notify)?,
                WillCommit::Committed(_)
            ));
        } else {
            // redb's one-phase commit can publish the complete transaction before sync_data
            // reports failure; the caller observes an error while the new state is durable.
            assert_eq!(mode, 1);
            assert_eq!(db.notification_batch(None, 128)?.len(), 2);
            assert!(db.read(METADATA, "notifications_usage".into())?.is_some());
            assert!(db.read(METADATA, "generation".into())?.is_some());
            assert!(db.stores().2.get(&record.message.topic)?.is_some());
            for t in &targets {
                assert!(
                    db.stores()
                        .1
                        .next_offline(&t.notification.client_id)?
                        .is_some()
                );
            }
        }
        assert!(matches!(
            db.commit_will(&record, &targets, None, queues, notify)?,
            WillCommit::Missing
        ));
        let rows = db.notification_batch(None, 128)?;
        assert_eq!(rows.len(), 2);
        assert_ne!(rows[0].1.version, rows[1].1.version);
        assert_eq!(db.allocate_generation()?, 3);
    }
    Ok(())
}

#[test]
fn corrupt_second_recipient_rolls_back_first_queue_and_wakeup() -> TestResult {
    let db = store(&Faults::new())?;
    let record = record()?;
    let targets = targets(&db, &record)?;
    db.stores().0.save_will(&record)?;
    db.write(OFFLINE, "second".into(), Some(vec![0xff]))?;
    assert!(
        db.commit_will(
            &record,
            &targets,
            None,
            OfflineLimits {
                max_entries: 8,
                max_bytes: 4096,
                drop_old: false
            },
            NotificationLimits {
                max_entries: 8,
                max_bytes: 4096,
                drop_old: false
            }
        )
        .is_err()
    );
    assert!(db.has_will(&record)?);
    assert!(db.stores().1.next_offline("first")?.is_none());
    assert!(db.notification_batch(None, 128)?.is_empty());
    Ok(())
}

#[test]
fn unreadable_second_recipient_session_rolls_back_first_queue_and_wakeup() -> TestResult {
    let db = store(&Faults::new())?;
    let record = record()?;
    let targets = targets(&db, &record)?;
    db.stores().0.save_will(&record)?;
    // The second session is decoded after the first queue was staged in the same transaction.
    db.write(SESSIONS, "second".into(), Some(vec![0xff]))?;
    assert!(
        db.commit_will(
            &record,
            &targets,
            None,
            OfflineLimits {
                max_entries: 8,
                max_bytes: 4096,
                drop_old: false
            },
            NotificationLimits {
                max_entries: 8,
                max_bytes: 4096,
                drop_old: false
            }
        )
        .is_err()
    );
    assert!(db.has_will(&record)?);
    assert!(db.stores().1.next_offline("first")?.is_none());
    assert!(db.notification_batch(None, 128)?.is_empty());
    assert!(db.read(METADATA, "notifications_usage".into())?.is_none());
    Ok(())
}

#[test]
fn refused_will_target_preserves_drop_old_queue_and_live_eviction_candidates() -> TestResult {
    let db = store(&Faults::new())?;
    let record = record()?;
    let targets = targets(&db, &record)?;
    db.stores().0.save_will(&record)?;
    let queues = OfflineLimits {
        max_entries: 1,
        max_bytes: 4096,
        drop_old: true,
    };
    let old = Message::new(
        record.message.topic.clone(),
        Bytes::from_static(b"keep"),
        QoS::AtLeastOnce,
    );
    db.stores().1.enqueue_offline("first", &old, None, queues)?;
    let notify = NotificationLimits {
        max_entries: 2,
        max_bytes: 4096,
        drop_old: false,
    };
    let durable = targets[1].notification.clone();
    db.put_notification(&durable, notify)?;
    let live = Notification {
        client_id: "live".into(),
        principal: "alice".into(),
        generation: 1,
        version: 999,
        kind: NotificationKind::Live {
            boot: 1,
            instance: 1,
            message: old.clone(),
            expiry: None,
        },
    };
    db.put_notification(&live, notify)?;
    let budget = db.read(METADATA, "notifications_usage".into())?;
    assert!(
        matches!(db.commit_will(&record, &targets[..1], None, queues,
        NotificationLimits { max_entries: 1, drop_old: true, ..notify })?, WillCommit::Committed(ref v) if v == &[Admission::OutboxFull])
    );
    assert_eq!(
        db.stores()
            .1
            .next_offline("first")?
            .ok_or("missing")?
            .message
            .payload,
        old.payload
    );
    assert_eq!(db.read(METADATA, "notifications_usage".into())?, budget);
    assert_eq!(db.notification_batch(None, 128)?.len(), 2);
    Ok(())
}
