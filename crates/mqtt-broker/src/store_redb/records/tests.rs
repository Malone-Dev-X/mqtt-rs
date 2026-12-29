use super::*;

#[test]
fn retained_records_preserve_properties_payload_qos_and_legacy_expiry()
-> Result<(), Box<dyn std::error::Error>> {
    for size in [0, 7, 65_536] {
        let mut message =
            RetainedMessage::new(TopicName::new("a//b")?, Bytes::from(vec![42; size]), 255);
        message
            .properties
            .insert(mqtt_proto::properties::Property::ContentType(
                "application/json".into(),
            ))?;
        let bytes = encode_retained(&message);
        assert_eq!(decode_retained(&bytes), Some(message.clone()));
        let record = decode_retained_record(&bytes).ok_or("record decode failed")?;
        assert_eq!(record.charged_bytes(), message.charged_bytes());
        assert_eq!(record.topic(), &message.topic);
        assert_eq!(record.expiry_at(), message.expiry_at);
        assert_eq!(record.into_message(), message);
        assert_eq!(decode_retained(&bytes[..bytes.len() - 8]), Some(message));
        for end in 0..14 {
            assert!(decode_retained(&bytes[..end]).is_none());
        }
        for tail in 1..8 {
            assert!(decode_retained(&bytes[..bytes.len() - tail]).is_none());
        }
    }
    Ok(())
}

#[test]
fn retained_records_reject_invalid_topics_and_properties() -> Result<(), Box<dyn std::error::Error>>
{
    let mut message = RetainedMessage::new(TopicName::new("a")?, Bytes::new(), 1);
    message
        .properties
        .insert(mqtt_proto::properties::Property::ContentType(
            "application/json".into(),
        ))?;
    let bytes = encode_retained(&message);
    let mut invalid_topic = bytes.clone();
    invalid_topic[4] = b'+';
    assert!(decode_retained(&invalid_topic).is_none());
    assert!(decode_retained_record(&invalid_topic).is_none());
    let mut invalid_property = bytes;
    // One-byte topic and empty payload put the property identifier after the length prefix.
    invalid_property[15] = 255;
    assert!(decode_retained(&invalid_property).is_none());
    assert!(decode_retained_record(&invalid_property).is_none());
    Ok(())
}

#[test]
fn retained_records_preserve_future_and_past_expiry() -> Result<(), Box<dyn std::error::Error>> {
    use std::time::{Duration, Instant};
    for deadline in [
        Instant::now() - Duration::from_secs(60),
        Instant::now() + Duration::from_secs(60),
    ] {
        let message =
            RetainedMessage::new(TopicName::new("a")?, Bytes::new(), 1).expiry_at(Some(deadline));
        let decoded = decode_retained(&encode_retained(&message)).ok_or("decode failed")?;
        let actual = decoded.expiry_at.ok_or("expiry missing")?;
        assert!(
            actual.max(deadline).duration_since(actual.min(deadline)) < Duration::from_millis(20)
        );
    }
    Ok(())
}
