use super::*;

#[test]
fn runtime_will_commits_queue_and_wakeup_once_and_rejects_stale_routes() -> TestResult {
    let faults = Faults::new();
    let db = store(&faults)?;
    let sessions = RedbSessionStore { store: db.clone() };
    let mut session = StoredSession::new("receiver", false).principal("alice");
    session.generation = 6;
    db.save_owned_session(&session, true)?;
    let record = crate::StoredWill {
        id: 9,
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
    };
    sessions.save_will(&record)?;
    let limits = OfflineLimits {
        max_entries: 8,
        max_bytes: 4096,
        drop_old: false,
    };
    let notify = NotificationLimits {
        max_entries: 8,
        max_bytes: 4096,
        drop_old: false,
    };
    let mut target = WillTarget {
        notification: Notification {
            client_id: "receiver".into(),
            principal: "alice".into(),
            generation: session.generation,
            version: 9,
            kind: NotificationKind::Durable,
        },
        message: record.message.clone(),
    };
    // Clean Start replaces the owner after routing has captured the previous generation.
    assert!(db.destroy_session("receiver", session.generation)?);
    session.generation = 7;
    db.save_owned_session(&session, true)?;
    let WillCommit::Committed(stale) =
        db.commit_will(&record, &[target.clone()], None, limits, notify)?
    else {
        return Err("missing decision".into());
    };
    assert!(db.read(OFFLINE, "receiver".into())?.is_none());
    assert!(db.notification_batch(None, 1)?.is_empty());
    sessions.save_will(&record)?;
    target.notification.generation = session.generation;
    let WillCommit::Committed(full) = db.commit_will(
        &record,
        &[target.clone()],
        None,
        limits,
        NotificationLimits {
            max_entries: 0,
            ..notify
        },
    )?
    else {
        return Err("missing decision".into());
    };
    assert_eq!(stale, [Admission::Stale]);
    assert_eq!(full, [Admission::OutboxFull]);
    sessions.save_will(&record)?;
    assert!(
        matches!(db.commit_will(&record, &[target.clone()], None, limits, notify)?,
        WillCommit::Committed(ref statuses) if statuses == &[Admission::Accepted])
    );
    assert!(matches!(
        db.commit_will(&record, &[target], None, limits, notify)?,
        WillCommit::Missing
    ));
    let messages = RedbMessageStore { store: db.clone() };
    let entry = messages.next_offline("receiver")?.ok_or("missing queue")?;
    assert_eq!(entry.message.payload, b"gone"[..]);
    assert_eq!(db.notification_batch(None, 128)?.len(), 1);
    messages.promote_offline("receiver", entry.sequence, None)?;
    assert!(messages.next_offline("receiver")?.is_none());
    assert!(db.notification_batch(None, 128)?.is_empty());
    Ok(())
}

#[test]
fn an_old_will_cannot_consume_a_replacement_schedule() -> TestResult {
    let db = store(&Faults::new())?;
    let sessions = RedbSessionStore { store: db.clone() };
    let old = crate::StoredWill {
        id: 1,
        identity: crate::Identity {
            client_id: "owner".into(),
            principal: "alice".into(),
            groups: Vec::new(),
        },
        message: Message::new(TopicName::new("will/test")?, Bytes::new(), QoS::AtLeastOnce),
        deadline: std::time::Instant::now(),
    };
    let mut replacement = old.clone();
    replacement.id = 2;
    sessions.save_will(&replacement)?;
    let limits = OfflineLimits {
        max_entries: 1,
        max_bytes: 4096,
        drop_old: false,
    };
    assert_eq!(db.recover_will(&old, &[], None, limits)?, 0);
    assert_eq!(sessions.list_wills()?[0].id, 2);
    Ok(())
}

#[test]
fn old_ack_cannot_clear_transactional_wakeup_after_queue_sequence_restarts() -> TestResult {
    let db = store(&Faults::new())?;
    let sessions = RedbSessionStore { store: db.clone() };
    let messages = RedbMessageStore { store: db.clone() };
    let mut session = StoredSession::new("receiver", false).principal("alice");
    session.generation = 7;
    db.save_owned_session(&session, true)?;
    let mut record = crate::StoredWill {
        id: 1,
        identity: crate::Identity {
            client_id: "owner".into(),
            principal: "alice".into(),
            groups: Vec::new(),
        },
        message: Message::new(TopicName::new("will/test")?, Bytes::new(), QoS::AtLeastOnce),
        deadline: std::time::Instant::now(),
    };
    let target = WillTarget {
        notification: Notification {
            client_id: "receiver".into(),
            principal: "alice".into(),
            generation: 7,
            version: 0,
            kind: NotificationKind::Durable,
        },
        message: record.message.clone(),
    };
    let queues = OfflineLimits {
        max_entries: 1,
        max_bytes: 4096,
        drop_old: false,
    };
    let notifications = NotificationLimits {
        max_entries: 1,
        max_bytes: 4096,
        drop_old: false,
    };
    sessions.save_will(&record)?;
    assert!(matches!(
        db.commit_will(&record, std::slice::from_ref(&target), None, queues, notifications)?,
        WillCommit::Committed(ref outcomes) if outcomes == &[Admission::Accepted]
    ));
    let old = db
        .notification_batch(None, 1)?
        .pop()
        .ok_or("missing wakeup")?;
    assert_eq!(
        messages
            .next_offline("receiver")?
            .ok_or("missing queue")?
            .sequence,
        0
    );
    messages.clear_offline("receiver")?;
    assert!(db.notification_batch(None, 1)?.is_empty());
    record.id = 2;
    sessions.save_will(&record)?;
    assert!(matches!(
        db.commit_will(&record, &[target], None, queues, notifications)?,
        WillCommit::Committed(ref outcomes) if outcomes == &[Admission::Accepted]
    ));
    let current = db
        .notification_batch(None, 1)?
        .pop()
        .ok_or("missing new wakeup")?;
    assert_eq!(current.0, old.0);
    assert!(current.1.version > old.1.version);
    assert_eq!(
        messages
            .next_offline("receiver")?
            .ok_or("missing new queue")?
            .sequence,
        0
    );
    // Remove only the raw queue so the nonempty-queue guard cannot mask a version regression.
    db.write(OFFLINE, "receiver".into(), None)?;
    assert!(!db.ack_notification(&old.0, 7, old.1.version)?);
    assert_eq!(db.notification_batch(None, 1)?.len(), 1);
    assert!(db.ack_notification(&current.0, 7, current.1.version)?);
    assert!(db.notification_batch(None, 1)?.is_empty());
    Ok(())
}
