use super::*;
use mqtt_proto::properties::Property;
use std::time::{Duration, Instant};

mod atomicity;
mod batch;
mod legacy;

fn queue_message(topic: &str, payload_len: usize) -> Result<Message, Box<dyn std::error::Error>> {
    let topic = TopicName::new(topic)?;
    Ok(Message::new(
        topic,
        Bytes::from(vec![7; payload_len]),
        QoS::AtLeastOnce,
    ))
}

fn entries(db: &RedbStore, client_id: &str) -> StoreResult<Vec<(String, Vec<u8>)>> {
    db.scan(OFFLINE_ENTRIES, Some(&prefix_client(client_id)))
}

#[test]
fn offline_entries_track_budget_drop_old_replay_and_reopen() -> TestResult {
    let faults = Faults::new();
    let messages = RedbMessageStore {
        store: store(&faults)?,
    };
    let client = "queue";
    let m0 = queue_message("t/x", 19)?;
    let m1 = queue_message("t/x", 19)?;
    let m2 = queue_message("t/x", 19)?;
    let m3 = queue_message("t/x", 19)?;
    let limits = OfflineLimits {
        max_entries: 3,
        max_bytes: 44,
        drop_old: false,
    };
    assert!(messages.enqueue_offline(client, &m0, None, limits)?);
    assert!(messages.enqueue_offline(client, &m1, None, limits)?);
    assert!(!messages.enqueue_offline(client, &m2, None, limits)?);
    assert_eq!(entries(&messages.store, client)?.len(), 2);
    assert_eq!(messages.next_offline(client)?.ok_or("missing")?.sequence, 0);
    drop(messages);

    let messages = RedbMessageStore {
        store: store(&faults)?,
    };
    assert_eq!(messages.next_offline(client)?.ok_or("missing")?.sequence, 0);
    let drop_old = OfflineLimits {
        drop_old: true,
        ..limits
    };
    assert!(messages.enqueue_offline(client, &m2, None, drop_old)?);
    assert_eq!(messages.next_offline(client)?.ok_or("missing")?.sequence, 1);
    assert_eq!(entries(&messages.store, client)?.len(), 2);
    assert_eq!(
        messages
            .store
            .read(OFFLINE, client.into())?
            .ok_or("missing metadata")?
            .len(),
        29
    );

    let entry_cap = OfflineLimits {
        max_entries: 1,
        max_bytes: 4096,
        drop_old: true,
    };
    assert!(messages.enqueue_offline(client, &m3, None, entry_cap)?);
    assert_eq!(messages.next_offline(client)?.ok_or("missing")?.sequence, 3);
    assert_eq!(entries(&messages.store, client)?.len(), 1);
    assert!(!messages.promote_offline(client, 1, None)?);
    assert!(messages.promote_offline(client, 3, None)?);
    assert!(messages.next_offline(client)?.is_none());
    assert!(messages.store.read(OFFLINE, client.into())?.is_none());
    assert!(entries(&messages.store, client)?.is_empty());

    assert!(messages.enqueue_offline(client, &m0, None, entry_cap)?);
    messages.clear_offline(client)?;
    assert!(messages.next_offline(client)?.is_none());
    assert!(entries(&messages.store, client)?.is_empty());
    Ok(())
}

#[test]
fn offline_purge_batches_client_queues_and_skips_unchanged_batch_commits() -> TestResult {
    let db = store(&Faults::new())?;
    let messages = RedbMessageStore { store: db.clone() };
    let now = Instant::now();
    let limits = OfflineLimits {
        max_entries: 4,
        max_bytes: 4096,
        drop_old: false,
    };
    let expired_at = Some(now - Duration::from_secs(1));
    for index in 0..128 {
        let client_id = format!("purge-{index:03}");
        assert!(messages.enqueue_offline(
            &client_id,
            &queue_message("t/e", 4)?,
            expired_at,
            limits
        )?);
    }
    let live = queue_message("t/live", 5)?;
    assert!(messages.enqueue_offline(
        "purge-live",
        &live,
        Some(now + Duration::from_secs(60)),
        limits
    )?);
    db.reset_commit_count();
    assert_eq!(messages.purge_expired_offline(now)?, 128);
    // Two full batches of 64 expired clients commit; the third batch only holds a live queue.
    assert_eq!(db.commit_count(), 2);
    for index in 0..128 {
        let client_id = format!("purge-{index:03}");
        assert!(messages.next_offline(&client_id)?.is_none());
    }
    let survivor = messages
        .next_offline("purge-live")?
        .ok_or("live entry missing")?;
    assert_eq!(survivor.message.payload, live.payload);
    Ok(())
}

#[test]
fn offline_purge_removes_expired_entries_and_preserves_sequence() -> TestResult {
    let faults = Faults::new();
    let messages = RedbMessageStore {
        store: store(&faults)?,
    };
    let client = "expiry";
    let now = Instant::now();
    let limits = OfflineLimits {
        max_entries: 4,
        max_bytes: 4096,
        drop_old: false,
    };
    let mut m0 = queue_message("t/x", 8)?;
    m0.properties
        .insert(Property::ContentType("text/plain".into()))?;
    let m1 = queue_message("t/y", 8)?;
    let m2 = queue_message("t/z", 8)?;
    assert!(messages.enqueue_offline(client, &m0, Some(now + Duration::from_secs(60)), limits)?);
    assert!(messages.enqueue_offline(client, &m1, Some(now - Duration::from_secs(1)), limits)?);
    assert!(messages.enqueue_offline(client, &m2, Some(now + Duration::from_secs(60)), limits)?);
    assert_eq!(messages.purge_expired_offline(now)?, 1);
    let front = messages.next_offline(client)?.ok_or("missing front")?;
    assert_eq!(front.sequence, 0);
    assert_eq!(front.message.properties, m0.properties);
    drop(messages);

    let messages = RedbMessageStore {
        store: store(&faults)?,
    };
    let front = messages.next_offline(client)?.ok_or("missing front")?;
    assert_eq!(front.sequence, 0);
    assert_eq!(entries(&messages.store, client)?.len(), 2);
    assert!(messages.promote_offline(client, 0, None)?);
    assert_eq!(messages.next_offline(client)?.ok_or("missing")?.sequence, 2);
    assert_eq!(messages.purge_expired_offline(Instant::now())?, 0);

    let expired = queue_message("t/e", 4)?;
    assert!(messages.enqueue_offline(
        client,
        &expired,
        Some(now - Duration::from_secs(1)),
        limits
    )?);
    assert_eq!(messages.purge_expired_offline(now)?, 1);
    assert!(messages.promote_offline(client, 2, None)?);
    assert!(messages.next_offline(client)?.is_none());
    assert!(entries(&messages.store, client)?.is_empty());
    Ok(())
}

#[test]
fn offline_corrupt_metadata_and_entry_are_reported() -> TestResult {
    let faults = Faults::new();
    let messages = RedbMessageStore {
        store: store(&faults)?,
    };
    let client = "corrupt";
    let message = queue_message("t/x", 4)?;
    let limits = OfflineLimits {
        max_entries: 4,
        max_bytes: 4096,
        drop_old: false,
    };
    messages.enqueue_offline(client, &message, None, limits)?;
    // A fixed-length metadata value with a bad version is not a legacy blob.
    messages
        .store
        .write(OFFLINE, client.into(), Some(vec![0xff; 29]))?;
    assert!(matches!(
        messages.next_offline(client),
        Err(BrokerError::Store(BrokerStoreError::CorruptRecord))
    ));
    assert!(matches!(
        messages.enqueue_offline(client, &message, None, limits),
        Err(BrokerError::Store(BrokerStoreError::CorruptRecord))
    ));
    assert!(matches!(
        messages.promote_offline(client, 0, None),
        Err(BrokerError::Store(BrokerStoreError::CorruptRecord))
    ));
    assert!(matches!(
        messages.purge_expired_offline(Instant::now()),
        Err(BrokerError::Store(BrokerStoreError::CorruptRecord))
    ));

    messages.store.write(OFFLINE, client.into(), None)?;
    messages.enqueue_offline(client, &message, None, limits)?;
    let key = entries(&messages.store, client)?[0].0.clone();
    messages
        .store
        .write(OFFLINE_ENTRIES, key, Some(vec![0xff]))?;
    assert!(matches!(
        messages.next_offline(client),
        Err(BrokerError::Store(BrokerStoreError::CorruptRecord))
    ));
    assert!(matches!(
        messages.promote_offline(client, 0, None),
        Err(BrokerError::Store(BrokerStoreError::CorruptRecord))
    ));
    assert!(matches!(
        messages.purge_expired_offline(Instant::now()),
        Err(BrokerError::Store(BrokerStoreError::CorruptRecord))
    ));
    Ok(())
}
