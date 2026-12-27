use super::*;
use crate::deliver::RoutedPublish;
use mqtt_proto::packet::SubscribeOptions;
mod crash;

#[test]
fn uncertain_will_save_resolves_against_reopened_storage() -> TestResult {
    let record = crate::StoredWill {
        id: 42,
        identity: crate::Identity {
            client_id: "owner".into(),
            principal: "alice".into(),
            groups: Vec::new(),
        },
        message: Message::new(
            TopicName::new("state/will")?,
            Bytes::new(),
            QoS::AtLeastOnce,
        ),
        deadline: std::time::Instant::now(),
    };
    for fail_sync in [false, true] {
        let faults = Faults::new();
        let db = store(&faults)?;
        if fail_sync {
            faults.sync_failure();
        } else {
            faults.disk_full();
        }
        assert!(db.stores().0.save_will(&record).is_err());
        drop(db);
        faults.recover();
        let reopened = store(&faults)?;
        // A sync error can leave a complete commit visible. Resolve by identity before retrying.
        let records = reopened.stores().0.list_wills()?;
        if reopened.has_will(&record)? {
            assert!(fail_sync);
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].id, record.id);
            reopened.cancel_will(&record)?;
        } else {
            assert!(records.is_empty());
        }
        assert!(!reopened.has_will(&record)?);
    }
    Ok(())
}

#[test]
fn failed_will_commit_preserves_all_three_tables_across_reopen() -> TestResult {
    let faults = Faults::new();
    let db = store(&faults)?;
    let topic = TopicName::new("state/will")?;
    let mut record = crate::StoredWill {
        id: 1,
        identity: crate::Identity {
            client_id: "owner".into(),
            principal: "alice".into(),
            groups: Vec::new(),
        },
        message: Message::new(topic.clone(), Bytes::from_static(b"gone"), QoS::AtLeastOnce)
            .retain(true),
        deadline: std::time::Instant::now(),
    };
    let publish = Publish::new(
        topic.clone(),
        record.message.payload.clone(),
        record.message.qos,
    );
    let deliveries = ["first", "second"].map(|id| {
        RoutedPublish::from_publish(
            &publish,
            id,
            SubscribeOptions::new(QoS::AtLeastOnce),
            Vec::new(),
        )
    });
    let limits = OfflineLimits {
        max_entries: 4,
        max_bytes: 4096,
        drop_old: false,
    };
    db.stores().0.save_will(&record)?;
    db.stores().2.set(
        &topic,
        Some(RetainedMessage::new(
            topic.clone(),
            Bytes::from_static(b"online"),
            1,
        )),
    )?;
    faults.disk_full();
    let failed = db.recover_will(&record, &deliveries, None, limits);
    drop(db);
    faults.recover();
    assert!(matches!(
        failed,
        Err(BrokerError::Store(BrokerStoreError::Backend(_)))
    ));
    let db = store(&faults)?;
    assert_eq!(db.stores().0.list_wills()?.len(), 1);
    assert_eq!(
        db.stores()
            .2
            .get(&topic)?
            .ok_or("missing previous value")?
            .payload
            .as_ref(),
        b"online"
    );
    for delivery in &deliveries {
        assert!(db.stores().1.next_offline(&delivery.client_id)?.is_none());
    }
    assert_eq!(db.recover_will(&record, &deliveries, None, limits)?, 2);
    drop(db);
    let db = store(&faults)?;
    let (sessions, messages, retained) = db.stores();
    assert!(sessions.list_wills()?.is_empty());
    assert_eq!(
        retained
            .get(&topic)?
            .ok_or("missing Will")?
            .payload
            .as_ref(),
        b"gone"
    );
    assert_eq!(db.recover_will(&record, &deliveries, None, limits)?, 0);
    for delivery in &deliveries {
        let id = &delivery.client_id;
        let head = messages.next_offline(id)?.ok_or("missing delivery")?;
        assert!(messages.promote_offline(id, head.sequence, None)?);
        assert!(messages.next_offline(id)?.is_none());
    }
    record.message.payload = Bytes::new();
    sessions.save_will(&record)?;
    db.recover_will(&record, &[], None, limits)?;
    assert!(retained.get(&topic)?.is_none());
    assert!(sessions.list_wills()?.is_empty());
    Ok(())
}

#[test]
fn corrupt_second_queue_rolls_back_first_recovered_delivery() -> TestResult {
    let db = store(&Faults::new())?;
    let messages = RedbMessageStore { store: db.clone() };
    let publish = Publish::new(
        TopicName::new("state/will")?,
        Bytes::from_static(b"gone"),
        QoS::AtLeastOnce,
    );
    let deliveries = ["first", "second"].map(|id| {
        RoutedPublish::from_publish(
            &publish,
            id,
            SubscribeOptions::new(QoS::AtLeastOnce),
            Vec::new(),
        )
    });
    let limits = OfflineLimits {
        max_entries: 1,
        max_bytes: 4096,
        drop_old: false,
    };
    db.write(OFFLINE, "second".into(), Some(vec![0xff]))?;
    assert!(matches!(
        messages.enqueue_recovered(&deliveries, None, limits),
        Err(BrokerError::Store(BrokerStoreError::CorruptRecord))
    ));
    assert!(messages.next_offline("first")?.is_none());
    db.write(OFFLINE, "second".into(), None)?;
    assert_eq!(messages.enqueue_recovered(&deliveries, None, limits)?, 2);
    assert_eq!(messages.enqueue_recovered(&deliveries, None, limits)?, 0);
    Ok(())
}
