use super::*;

#[test]
fn matching_validates_unmatched_records_and_uses_message_topics()
-> Result<(), Box<dyn std::error::Error>> {
    let retained = limited_store()?;
    let (topic, message) = topic_message("actual/topic", b"payload")?;
    retained.store.write(
        RETAINED,
        "unrelated/key".into(),
        Some(encode_retained(&message)),
    )?;
    let matched = retained.matching(&TopicFilter::new("actual/+")?)?;
    assert_eq!(matched, vec![message]);
    assert!(
        retained
            .matching(&TopicFilter::new("unrelated/#")?)?
            .is_empty()
    );
    retained
        .store
        .write(RETAINED, "zzz/corrupt".into(), Some(vec![0xff]))?;
    assert!(matches!(
        retained.matching(&TopicFilter::new("missing/#")?),
        Err(BrokerError::Store(BrokerStoreError::CorruptRecord))
    ));
    assert!(matches!(
        retained.can_set(
            &topic,
            &RetainedMessage::new(topic.clone(), Bytes::new(), 1)
        ),
        Err(BrokerError::Store(BrokerStoreError::CorruptRecord))
    ));
    Ok(())
}

#[test]
fn matching_preserves_scan_order_and_message_contents() -> Result<(), Box<dyn std::error::Error>> {
    let retained = limited_store()?;
    let (_, mut first) = topic_message("z/first", b"first")?;
    first.qos = 255;
    first
        .properties
        .insert(mqtt_proto::properties::Property::ContentType(
            "text/plain".into(),
        ))?;
    let (_, second) = topic_message("a/second", &[42; 65_536])?;
    retained
        .store
        .write(RETAINED, "b/key".into(), Some(encode_retained(&second)))?;
    let mut legacy = encode_retained(&first);
    legacy.truncate(legacy.len() - 8);
    retained
        .store
        .write(RETAINED, "a/key".into(), Some(legacy))?;
    assert_eq!(
        retained.matching(&TopicFilter::new("#")?)?,
        vec![first, second]
    );
    Ok(())
}
