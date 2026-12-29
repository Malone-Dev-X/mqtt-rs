use super::*;
use crate::StoredWill;
use mqtt_proto::{Message, QoS};
use std::time::{Duration, Instant};

#[test]
fn legacy_retained_data_backfills_usage_on_write_and_open() -> Result<(), Box<dyn std::error::Error>>
{
    let path = std::env::temp_dir().join(format!(
        "mqtt-retained-usage-{}-{}.redb",
        std::process::id(),
        rand::random::<u64>()
    ));
    let outcome = legacy_backfill(&path);
    let _ = std::fs::remove_file(&path);
    outcome
}

fn legacy_backfill(path: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    let (topic_a, a) = message("legacy/a", 12)?;
    let (topic_b, b) = message("legacy/b", 7)?;
    let limits = RetainedLimits {
        max_entries: 2,
        max_bytes: a.charged_bytes() + b.charged_bytes(),
    };
    let store = RedbStore::open(path)?;
    store.write(RETAINED, topic_a.as_str().into(), Some(encode_retained(&a)))?;
    store.write(RETAINED, topic_b.as_str().into(), Some(encode_retained(&b)))?;
    assert!(store.read(METADATA, USAGE_KEY.into())?.is_none());
    let retained = RedbRetainedStore {
        store: store.clone(),
        limits,
    };
    let (topic_c, c) = message("legacy/c", 1)?;
    assert!(!retained.can_set(&topic_c, &c)?);
    assert!(store.read(METADATA, USAGE_KEY.into())?.is_none());
    assert!(matches!(
        retained.set(&topic_c, Some(c.clone())),
        Err(BrokerError::RetainedQuota)
    ));
    assert!(store.read(METADATA, USAGE_KEY.into())?.is_none());
    retained.set(&topic_b, None)?;
    assert_eq!(usage(&store)?, (1, a.charged_bytes()));
    drop(retained);
    drop(store);

    let store = RedbStore::open(path)?;
    assert_eq!(usage(&store)?, (1, a.charged_bytes()));
    store.write(RETAINED, topic_b.as_str().into(), Some(encode_retained(&b)))?;
    assert!(store.read(METADATA, USAGE_KEY.into())?.is_none());
    drop(store);

    let store = RedbStore::open(path)?;
    assert_eq!(usage(&store)?, (2, a.charged_bytes() + b.charged_bytes()));
    store.write(RETAINED, "legacy/corrupt".into(), Some(vec![0xff]))?;
    drop(store);

    let store = RedbStore::open(path)?;
    assert!(store.read(METADATA, USAGE_KEY.into())?.is_none());
    let retained = RedbRetainedStore {
        store,
        limits: RetainedLimits::default(),
    };
    assert_corrupt(retained.can_set(&topic_c, &c));
    assert_corrupt(retained.set(&topic_a, Some(a)));
    Ok(())
}

#[test]
fn purge_expired_retained_releases_usage_across_reopen() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::temp_dir().join(format!(
        "mqtt-retained-purge-{}-{}.redb",
        std::process::id(),
        rand::random::<u64>()
    ));
    let outcome = purge_expired(&path);
    let _ = std::fs::remove_file(&path);
    outcome
}

fn purge_expired(path: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    let topic = TopicName::new("retained/expired")?;
    let expired = RetainedMessage::new(topic.clone(), Bytes::from_static(b"old"), 1)
        .expiry_at(Some(Instant::now() - Duration::from_secs(1)));
    let store = RedbStore::open(path)?;
    let retained = RedbRetainedStore {
        store: store.clone(),
        limits: RetainedLimits::default(),
    };
    retained.set(&topic, Some(expired.clone()))?;
    assert_eq!(usage(&store)?, (1, expired.charged_bytes()));
    assert_eq!(retained.purge_expired_retained(Instant::now())?, 1);
    assert_eq!(usage(&store)?, (0, 0));
    assert!(retained.get(&topic)?.is_none());
    drop(retained);
    drop(store);

    let store = RedbStore::open(path)?;
    assert_eq!(usage(&store)?, (0, 0));
    Ok(())
}

fn will(
    id: u64,
    topic: &TopicName,
    payload: &'static [u8],
) -> Result<StoredWill, Box<dyn std::error::Error>> {
    Ok(StoredWill {
        id,
        identity: crate::Identity {
            client_id: "owner".into(),
            principal: "alice".into(),
            groups: Vec::new(),
        },
        message: Message::new(topic.clone(), Bytes::from_static(payload), QoS::AtLeastOnce)
            .retain(true),
        deadline: Instant::now(),
    })
}

#[test]
fn will_retained_updates_maintain_usage_and_roll_back() -> Result<(), Box<dyn std::error::Error>> {
    let retained = memory_store(RetainedLimits::default())?;
    let topic = TopicName::new("will/state")?;
    let limits = OfflineLimits {
        max_entries: 0,
        max_bytes: 0,
        drop_old: false,
    };
    let first = will(7, &topic, b"gone")?;
    retained.store.stores().0.save_will(&first)?;
    retained.store.fail_next_commit();
    assert!(
        retained
            .store
            .recover_will(&first, &[], None, limits)
            .is_err()
    );
    assert!(retained.store.read(METADATA, USAGE_KEY.into())?.is_none());
    assert!(retained.get(&topic)?.is_none());
    assert!(retained.store.has_will(&first)?);
    assert_eq!(retained.store.recover_will(&first, &[], None, limits)?, 0);
    let stored = retained.get(&topic)?.ok_or("missing retained Will")?;
    assert_eq!(stored.payload.as_ref(), b"gone");
    assert_eq!(usage(&retained.store)?, (1, stored.charged_bytes()));
    assert!(!retained.store.has_will(&first)?);
    let second = will(8, &topic, b"")?;
    retained.store.stores().0.save_will(&second)?;
    assert_eq!(retained.store.recover_will(&second, &[], None, limits)?, 0);
    assert!(retained.get(&topic)?.is_none());
    assert_eq!(usage(&retained.store)?, (0, 0));
    Ok(())
}
