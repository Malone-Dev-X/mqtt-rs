use super::*;

#[test]
fn encoded_len_counts_property_values_and_mqtt_version_prefix() {
    let mut props = Properties::new();
    props
        .insert(Property::PayloadFormatIndicator(true))
        .unwrap();
    props.insert(Property::MessageExpiryInterval(60)).unwrap();
    props.insert(Property::ContentType("é".into())).unwrap();
    props
        .insert(Property::CorrelationData(bytes::Bytes::from_static(b"bin")))
        .unwrap();
    props.insert(Property::SubscriptionIdentifier(128)).unwrap();
    props
        .insert(Property::UserProp(
            super::UserProperty::new("键", "值").unwrap(),
        ))
        .unwrap();

    // Body: 2 (id + byte) + 5 (id + u32) + 5 (id + u16 string length + 2 UTF-8 bytes)
    // + 6 (id + u16 binary length + 3 bytes) + 3 (id + two-byte varint)
    // + 11 (id + two UTF-8 strings, each with a two-byte length) = 32; v5 adds
    // the one-byte property-length prefix, while v3 omits all properties.
    assert_eq!(props.encoded_len(ProtocolVersion::V5).unwrap(), 33);
    assert_eq!(props.encoded_len(ProtocolVersion::V311).unwrap(), 0);
    assert_eq!(props.encoded_len(ProtocolVersion::V31).unwrap(), 0);
}

#[test]
fn encoded_len_uses_variable_integer_width_for_property_body() {
    let mut props = Properties::new();
    for index in 0..10 {
        props
            .insert(Property::UserProp(
                super::UserProperty::new(format!("k{index:02}"), "v".repeat(9)).unwrap(),
            ))
            .unwrap();
    }
    // Each User Property is 1 + 2 + 3 + 2 + 9 = 17 bytes; body = 170,
    // so the MQTT property-length prefix occupies two bytes.
    assert_eq!(props.encoded_len(ProtocolVersion::V5).unwrap(), 172);
}

#[test]
fn encoded_len_covers_every_property_variant() {
    let lengths = [
        2, 5, 9, 9, 7, 2, 5, 10, 3, 8, 7, 2, 5, 2, 7, 13, 7, 3, 3, 3, 2, 2, 7, 5, 2, 2, 2,
    ];
    let variants = all_property_variants();
    assert_eq!(variants.len(), lengths.len());
    for (property, body) in variants.into_iter().zip(lengths) {
        let props: Properties = [property].into_iter().collect();
        assert_eq!(props.encoded_len(ProtocolVersion::V5).unwrap(), body + 1);
    }
}

#[test]
fn encoded_len_property_prefix_changes_at_128_bytes() {
    for (value_len, expected) in [(122, 128), (123, 130)] {
        let props: Properties = [Property::UserProp(
            super::UserProperty::new("", "x".repeat(value_len)).unwrap(),
        )]
        .into_iter()
        .collect();
        assert_eq!(props.encoded_len(ProtocolVersion::V5).unwrap(), expected);
    }
}
