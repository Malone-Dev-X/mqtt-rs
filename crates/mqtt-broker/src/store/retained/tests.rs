use super::*;
use bytes::Bytes;
use std::time::Duration;

fn message(
    topic: &str,
    payload: &[u8],
) -> Result<(TopicName, RetainedMessage), Box<dyn std::error::Error>> {
    let topic = TopicName::new(topic)?;
    let message = RetainedMessage::new(topic.clone(), Bytes::copy_from_slice(payload), 1);
    Ok((topic, message))
}

#[test]
fn memory_store_charges_entries_and_bytes_inclusively() -> Result<(), Box<dyn std::error::Error>> {
    let limits = RetainedLimits {
        max_entries: 1,
        max_bytes: 1_000,
    };
    let retained = InMemoryRetainedStore::with_limits(limits);
    let (a, first) = message("a", b"x")?;
    let (b, second) = message("b", b"x")?;
    retained.set(&a, Some(first.clone()))?;
    retained.set(&a, Some(first))?;
    assert_eq!(retained.matching(&TopicFilter::new("#")?)?.len(), 1);
    assert_eq!(retained.purge_expired_retained(Instant::now())?, 0);
    assert_eq!(retained.matching(&TopicFilter::new("#")?)?.len(), 1);
    assert!(matches!(
        retained.set(&b, Some(second)),
        Err(crate::error::BrokerError::RetainedQuota)
    ));
    assert!(retained.get(&b)?.is_none());
    Ok(())
}

#[test]
fn memory_store_keeps_unmodified_retained_value_on_quota_rejection()
-> Result<(), Box<dyn std::error::Error>> {
    let limits = RetainedLimits {
        max_entries: 0,
        max_bytes: 106,
    };
    let retained = InMemoryRetainedStore::with_limits(limits);
    let (topic, original) = message("sensor/state", b"12345")?;
    retained.set(&topic, Some(original))?;
    let old = retained.get(&topic)?.ok_or("missing old value")?;
    let oversized = RetainedMessage::new(topic.clone(), Bytes::from(vec![b'n'; 95]), 1);
    assert!(matches!(
        retained.set(&topic, Some(oversized)),
        Err(crate::error::BrokerError::RetainedQuota)
    ));
    let after = retained.get(&topic)?.ok_or("old value torn down")?;
    assert_eq!(after.charged_bytes(), old.charged_bytes());
    assert_eq!(after.payload, old.payload);
    let exact = RetainedMessage::new(topic.clone(), Bytes::from(vec![b'n'; 94]), 1);
    retained.set(&topic, Some(exact))?;
    assert_eq!(
        retained
            .get(&topic)?
            .ok_or("replacement not stored")?
            .charged_bytes(),
        106
    );
    retained.set(&topic, None)?;
    assert!(retained.get(&topic)?.is_none());
    Ok(())
}

#[test]
fn memory_store_tracks_charged_bytes_incrementally() -> Result<(), Box<dyn std::error::Error>> {
    let retained = InMemoryRetainedStore::default();
    let (a, first) = message("a", b"12345")?;
    let (b, second) = message("b", b"678")?;
    retained.set(&a, Some(first.clone()))?;
    retained.set(&b, Some(second.clone()))?;
    assert_eq!(
        retained.bytes.load(Ordering::Relaxed),
        first.charged_bytes() + second.charged_bytes()
    );

    let bigger = RetainedMessage::new(a.clone(), Bytes::from_static(b"0123456789"), 1);
    retained.set(&a, Some(bigger.clone()))?;
    assert_eq!(
        retained.bytes.load(Ordering::Relaxed),
        bigger.charged_bytes() + second.charged_bytes()
    );

    retained.set(&a, None)?;
    assert_eq!(
        retained.bytes.load(Ordering::Relaxed),
        second.charged_bytes()
    );

    let (c, expiring) = message("c", b"xy")?;
    let expiring = expiring.expiry_at(Some(Instant::now() - Duration::from_secs(1)));
    retained.set(&c, Some(expiring))?;
    assert_eq!(retained.purge_expired_retained(Instant::now())?, 1);
    assert_eq!(
        retained.bytes.load(Ordering::Relaxed),
        second.charged_bytes()
    );
    Ok(())
}

#[test]
fn memory_store_counts_expired_entries_until_removal_and_reuses_their_charge()
-> Result<(), Box<dyn std::error::Error>> {
    let limits = RetainedLimits {
        max_entries: 1,
        max_bytes: 0,
    };
    let retained = InMemoryRetainedStore::with_limits(limits);
    let (a, expired) = message("a", b"x")?;
    let (b, other) = message("b", b"y")?;
    let past = Instant::now() - Duration::from_secs(1);
    retained.set(&a, Some(expired.expiry_at(Some(past))))?;
    assert!(matches!(
        retained.set(&b, Some(other)),
        Err(crate::error::BrokerError::RetainedQuota)
    ));
    let replacement = RetainedMessage::new(a.clone(), Bytes::from_static(b"replacement"), 1);
    retained.set(&a, Some(replacement))?;
    retained.set(&a, None)?;
    retained.set(&b, Some(message("b", b"y")?.1))?;
    Ok(())
}
