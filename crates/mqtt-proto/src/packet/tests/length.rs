use super::*;

#[test]
fn publish_encoded_len_counts_complete_frame_and_qos_packet_id() {
    let topic = TopicName::new("é").unwrap();
    let payload = bytes::Bytes::from_static(b"data");

    let qos0 = Publish::new(topic.clone(), payload.clone(), QoS::AtMostOnce);
    // Body: topic length (2) + UTF-8 bytes (2) + payload (4) = 8;
    // fixed header (1) + Remaining Length (1) + body = 10.
    assert_eq!(qos0.encoded_len(crate::ProtocolVersion::V311).unwrap(), 10);
    // MQTT 5 adds the one-byte empty property section.
    assert_eq!(qos0.encoded_len(crate::ProtocolVersion::V5).unwrap(), 11);

    let qos1 =
        Publish::new(topic.clone(), payload.clone(), QoS::AtLeastOnce).packet_id(Some(pid(7)));
    assert_eq!(qos1.encoded_len(crate::ProtocolVersion::V311).unwrap(), 12);

    let qos2 = Publish::new(topic, payload, QoS::ExactlyOnce).packet_id(Some(pid(8)));
    assert_eq!(qos2.encoded_len(crate::ProtocolVersion::V5).unwrap(), 13);
}

#[test]
fn publish_encoded_len_tracks_remaining_length_boundaries() {
    let topic = TopicName::new("t").unwrap();

    let at_127 = Publish::new(
        topic.clone(),
        bytes::Bytes::from(vec![0; 124]),
        QoS::AtMostOnce,
    );
    assert_eq!(
        at_127.encoded_len(crate::ProtocolVersion::V311).unwrap(),
        129
    );

    let at_128 = Publish::new(
        topic.clone(),
        bytes::Bytes::from(vec![0; 125]),
        QoS::AtMostOnce,
    );
    assert_eq!(
        at_128.encoded_len(crate::ProtocolVersion::V311).unwrap(),
        131
    );

    let at_16_383 = Publish::new(
        topic.clone(),
        bytes::Bytes::from(vec![0; 16_380]),
        QoS::AtMostOnce,
    );
    assert_eq!(
        at_16_383.encoded_len(crate::ProtocolVersion::V311).unwrap(),
        16_386
    );

    let at_16_384 = Publish::new(topic, bytes::Bytes::from(vec![0; 16_381]), QoS::AtMostOnce);
    assert_eq!(
        at_16_384.encoded_len(crate::ProtocolVersion::V311).unwrap(),
        16_388
    );
}

#[test]
fn remaining_length_width_rejects_values_above_mqtt_maximum() {
    assert_eq!(crate::wire::remaining_length_width(268_435_455), Ok(4));
    assert_eq!(
        crate::wire::remaining_length_width(268_435_456),
        Err(ProtoError::MalformedVarint)
    );
}
