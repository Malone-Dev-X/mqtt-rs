use super::*;
use crate::store_redb::offline::encode_legacy;

fn queue_message(topic: &str, payload_len: usize) -> Result<Message, Box<dyn std::error::Error>> {
    let topic = TopicName::new(topic)?;
    Ok(Message::new(
        topic,
        Bytes::from(vec![9; payload_len]),
        QoS::AtLeastOnce,
    ))
}

#[test]
fn legacy_blob_reads_and_migrates_on_write_and_purge() -> TestResult {
    let faults = Faults::new();
    let messages = RedbMessageStore {
        store: store(&faults)?,
    };
    let client = "legacy";
    let limits = OfflineLimits {
        max_entries: 4,
        max_bytes: 4096,
        drop_old: false,
    };
    let mut m0 = queue_message("t/x", 6)?;
    m0.properties
        .insert(mqtt_proto::properties::Property::PayloadFormatIndicator(
            true,
        ))?;
    let m1 = queue_message("t/y", 6)?;
    let mut legacy = OfflineQueue::default();
    assert!(legacy.push(&m0, None, limits));
    assert!(legacy.push(&m1, None, limits));
    messages
        .store
        .write(OFFLINE, client.into(), Some(encode_legacy(&legacy)))?;
    drop(messages);
    let messages = RedbMessageStore {
        store: store(&faults)?,
    };
    assert_eq!(
        messages
            .next_offline(client)?
            .ok_or("missing legacy front")?
            .sequence,
        0
    );
    let m2 = queue_message("t/z", 6)?;
    assert!(messages.enqueue_offline(client, &m2, None, limits)?);
    assert_eq!(
        messages
            .store
            .read(OFFLINE, client.into())?
            .ok_or("missing metadata")?
            .len(),
        29
    );
    assert_eq!(entries(&messages.store, client)?.len(), 3);
    for expected in 0..=2 {
        let front = messages.next_offline(client)?.ok_or("missing")?;
        assert_eq!(front.sequence, expected);
        if expected == 0 {
            assert_eq!(front.message.properties, m0.properties);
        }
        assert!(messages.promote_offline(client, expected, None)?);
    }
    assert!(messages.next_offline(client)?.is_none());

    let expired_client = "legacy-expired";
    let now = Instant::now();
    let expired = queue_message("t/e", 3)?;
    let future = queue_message("t/f", 3)?;
    let mut legacy = OfflineQueue::default();
    assert!(legacy.push(&expired, Some(now - Duration::from_secs(1)), limits));
    assert!(legacy.push(&future, Some(now + Duration::from_secs(60)), limits));
    messages
        .store
        .write(OFFLINE, expired_client.into(), Some(encode_legacy(&legacy)))?;
    assert_eq!(messages.purge_expired_offline(now)?, 1);
    assert_eq!(
        messages
            .next_offline(expired_client)?
            .ok_or("missing future")?
            .sequence,
        1
    );
    assert_eq!(
        messages
            .store
            .read(OFFLINE, expired_client.into())?
            .ok_or("missing metadata")?
            .len(),
        29
    );
    assert_eq!(entries(&messages.store, expired_client)?.len(), 1);
    Ok(())
}

#[test]
fn corrupt_legacy_blob_is_reported() -> TestResult {
    let faults = Faults::new();
    let messages = RedbMessageStore {
        store: store(&faults)?,
    };
    let client = "legacy-corrupt";
    let limits = OfflineLimits {
        max_entries: 4,
        max_bytes: 4096,
        drop_old: false,
    };
    let message = queue_message("t/x", 4)?;
    messages
        .store
        .write(OFFLINE, client.into(), Some(vec![0xff]))?;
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
    Ok(())
}
