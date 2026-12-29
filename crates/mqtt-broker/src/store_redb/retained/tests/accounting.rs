use super::*;
use mqtt_proto::properties::Property;

mod legacy;

const USAGE_KEY: &str = "retained_usage";

pub(super) fn memory_store(
    limits: RetainedLimits,
) -> Result<RedbRetainedStore, Box<dyn std::error::Error>> {
    let db =
        redb::Database::builder().create_with_backend(redb::backends::InMemoryBackend::new())?;
    let store = RedbStore::from_db(Arc::new(db));
    for table in [RETAINED, METADATA] {
        store.write(table, "init".into(), None)?;
    }
    Ok(RedbRetainedStore { store, limits })
}

pub(super) fn message(
    topic: &str,
    payload_len: usize,
) -> Result<(TopicName, RetainedMessage), Box<dyn std::error::Error>> {
    let topic = TopicName::new(topic)?;
    let message = RetainedMessage::new(topic.clone(), Bytes::from(vec![42; payload_len]), 1);
    Ok((topic, message))
}

pub(super) fn usage(db: &RedbStore) -> Result<(usize, usize), Box<dyn std::error::Error>> {
    let raw = db
        .read(METADATA, USAGE_KEY.into())?
        .ok_or("missing retained usage")?;
    assert_eq!(raw.len(), 16);
    let entries = u64::from_le_bytes(raw[..8].try_into()?) as usize;
    let bytes = u64::from_le_bytes(raw[8..].try_into()?) as usize;
    Ok((entries, bytes))
}

pub(super) fn assert_corrupt<T>(result: StoreResult<T>) {
    assert!(matches!(
        result,
        Err(BrokerError::Store(BrokerStoreError::CorruptRecord))
    ));
}

#[test]
fn retained_usage_tracks_replacement_deletion_and_properties()
-> Result<(), Box<dyn std::error::Error>> {
    let (topic_a, a) = message("a", 20)?;
    let (topic_b, b) = message("b", 10)?;
    let mut b_prop = RetainedMessage::new(topic_b.clone(), Bytes::from_static(b"1"), 1);
    b_prop
        .properties
        .insert(Property::PayloadFormatIndicator(true))?;
    assert!(b_prop.charged_bytes() > topic_b.as_str().len() + 1);
    let max_bytes = a.charged_bytes() + b.charged_bytes();
    assert!(a.charged_bytes() + b_prop.charged_bytes() <= max_bytes);
    let (_, a_small) = message("a", 2)?;
    let c_bytes = max_bytes - b_prop.charged_bytes();
    let (topic_c, c) = message("c", c_bytes - "c".len())?;
    let a_large = RetainedMessage::new(topic_a.clone(), Bytes::from(vec![7; max_bytes]), 1);

    let retained = memory_store(RetainedLimits {
        max_entries: 2,
        max_bytes,
    })?;
    retained.set(&topic_a, Some(a.clone()))?;
    assert_eq!(usage(&retained.store)?, (1, a.charged_bytes()));
    retained.set(&topic_b, Some(b))?;
    assert_eq!(usage(&retained.store)?, (2, max_bytes));
    retained.set(&topic_b, Some(b_prop.clone()))?;
    assert_eq!(
        usage(&retained.store)?,
        (2, a.charged_bytes() + b_prop.charged_bytes())
    );

    assert!(!retained.can_set(&topic_c, &c)?);
    assert!(matches!(
        retained.set(&topic_c, Some(c.clone())),
        Err(BrokerError::RetainedQuota)
    ));
    assert_eq!(
        usage(&retained.store)?,
        (2, a.charged_bytes() + b_prop.charged_bytes())
    );
    assert!(retained.get(&topic_c)?.is_none());
    assert!(matches!(
        retained.set(&topic_a, Some(a_large)),
        Err(BrokerError::RetainedQuota)
    ));
    assert_eq!(
        retained.get(&topic_a)?.ok_or("missing old value")?.payload,
        a.payload
    );
    assert_eq!(
        usage(&retained.store)?,
        (2, a.charged_bytes() + b_prop.charged_bytes())
    );

    retained.set(&topic_a, Some(a_small.clone()))?;
    assert_eq!(
        usage(&retained.store)?,
        (2, a_small.charged_bytes() + b_prop.charged_bytes())
    );
    assert!(matches!(
        retained.set(&topic_c, Some(c.clone())),
        Err(BrokerError::RetainedQuota)
    ));
    retained.set(&topic_a, None)?;
    assert_eq!(usage(&retained.store)?, (1, b_prop.charged_bytes()));
    retained.set(&topic_c, Some(c))?;
    assert_eq!(usage(&retained.store)?, (2, max_bytes));
    retained.set(&topic_c, None)?;
    retained.set(&topic_b, None)?;
    assert_eq!(usage(&retained.store)?, (0, 0));
    assert!(retained.list()?.is_empty());
    Ok(())
}

#[test]
fn corrupt_usage_and_raw_writes_fall_back_to_scanning() -> Result<(), Box<dyn std::error::Error>> {
    let retained = memory_store(RetainedLimits::default())?;
    let (topic_a, a) = message("a", 5)?;
    let (topic_b, b) = message("b", 3)?;
    retained.set(&topic_a, Some(a.clone()))?;
    assert_eq!(usage(&retained.store)?, (1, a.charged_bytes()));
    retained
        .store
        .write(RETAINED, topic_b.as_str().into(), Some(encode_retained(&b)))?;
    assert!(retained.store.read(METADATA, USAGE_KEY.into())?.is_none());
    assert!(retained.can_set(&topic_a, &a)?);
    assert!(retained.store.read(METADATA, USAGE_KEY.into())?.is_none());
    retained.set(&topic_b, Some(b.clone()))?;
    let total = a.charged_bytes() + b.charged_bytes();
    assert_eq!(usage(&retained.store)?, (2, total));

    retained
        .store
        .write(RETAINED, "zzz/corrupt".into(), Some(vec![0xff]))?;
    assert_corrupt(retained.can_set(&topic_a, &a));
    assert_corrupt(retained.set(&topic_a, Some(a.clone())));
    retained.store.write(RETAINED, "zzz/corrupt".into(), None)?;
    assert!(retained.can_set(&topic_a, &a)?);
    retained.set(&topic_a, Some(a.clone()))?;
    assert_eq!(usage(&retained.store)?, (2, total));

    retained
        .store
        .write(METADATA, USAGE_KEY.into(), Some(vec![0; 3]))?;
    assert_corrupt(retained.can_set(&topic_a, &a));
    assert_corrupt(retained.set(&topic_b, Some(b.clone())));
    assert_eq!(retained.matching(&TopicFilter::new("#")?)?.len(), 2);
    retained.store.write(METADATA, USAGE_KEY.into(), None)?;
    assert!(retained.can_set(&topic_a, &a)?);
    retained.set(&topic_b, Some(b))?;
    assert_eq!(usage(&retained.store)?, (2, total));
    Ok(())
}

#[test]
fn expired_retained_purge_batches_commits_and_releases_usage()
-> Result<(), Box<dyn std::error::Error>> {
    let retained = memory_store(RetainedLimits::default())?;
    let now = Instant::now();
    let past = now - Duration::from_secs(1);
    let mut expired_topics = Vec::new();
    for index in 0..130 {
        let (topic, message) = message(&format!("expired/{index:03}"), 5)?;
        retained.set(&topic, Some(message.expiry_at(Some(past))))?;
        expired_topics.push(topic);
    }
    let (live_topic, live) = message("live", 4)?;
    retained.set(&live_topic, Some(live.clone()))?;
    retained.store.reset_commit_count();
    assert_eq!(retained.purge_expired_retained(now)?, 130);
    assert_eq!(retained.store.commit_count(), 3);
    assert_eq!(usage(&retained.store)?, (1, live.charged_bytes()));
    assert_eq!(retained.get(&live_topic)?.ok_or("live missing")?, live);
    for topic in expired_topics {
        assert!(retained.get(&topic)?.is_none());
    }
    Ok(())
}

#[test]
fn expired_retained_purge_rolls_back_whole_batch_on_commit_failure()
-> Result<(), Box<dyn std::error::Error>> {
    let retained = memory_store(RetainedLimits::default())?;
    let now = Instant::now();
    let past = now - Duration::from_secs(1);
    let (topic_a, a) = message("expired/a", 8)?;
    let a = a.expiry_at(Some(past));
    let (topic_b, b) = message("expired/b", 4)?;
    let b = b.expiry_at(Some(past));
    let (live_topic, live) = message("live", 2)?;
    retained.set(&topic_a, Some(a))?;
    retained.set(&topic_b, Some(b))?;
    retained.set(&live_topic, Some(live.clone()))?;
    let expected_usage = usage(&retained.store)?;
    retained.store.reset_commit_count();
    retained.store.fail_next_commit();
    assert!(retained.purge_expired_retained(now).is_err());
    assert_eq!(retained.store.commit_count(), 0);
    assert_eq!(usage(&retained.store)?, expected_usage);
    assert!(retained.get(&topic_a)?.is_some());
    assert!(retained.get(&topic_b)?.is_some());
    assert_eq!(retained.purge_expired_retained(now)?, 2);
    assert_eq!(retained.store.commit_count(), 1);
    assert_eq!(usage(&retained.store)?, (1, live.charged_bytes()));
    assert!(retained.get(&topic_a)?.is_none());
    assert!(retained.get(&topic_b)?.is_none());
    assert_eq!(retained.get(&live_topic)?.ok_or("live missing")?, live);
    Ok(())
}

#[test]
fn failed_retained_commit_preserves_usage_and_records() -> Result<(), Box<dyn std::error::Error>> {
    let retained = memory_store(RetainedLimits::default())?;
    let (topic_a, a) = message("a", 8)?;
    let (topic_b, b) = message("b", 4)?;
    retained.set(&topic_a, Some(a.clone()))?;
    retained.store.fail_next_commit();
    assert!(retained.set(&topic_b, Some(b.clone())).is_err());
    assert!(retained.get(&topic_b)?.is_none());
    assert_eq!(usage(&retained.store)?, (1, a.charged_bytes()));
    retained.set(&topic_b, Some(b.clone()))?;
    let total = a.charged_bytes() + b.charged_bytes();
    assert_eq!(usage(&retained.store)?, (2, total));
    retained.store.fail_next_commit();
    assert!(retained.set(&topic_a, None).is_err());
    assert!(retained.get(&topic_a)?.is_some());
    assert_eq!(usage(&retained.store)?, (2, total));
    Ok(())
}
