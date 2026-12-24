#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use mqtt_proto::properties::Properties;
use mqtt_proto::qos::QoS;
use mqtt_proto::topic::TopicName;
use proptest::prelude::*;

proptest! {
    #[test]
    fn publish_roundtrip_prop(
        topic in "[a-zA-Z]{1,8}/[a-zA-Z0-9]{0,8}",
        payload in proptest::collection::vec(any::<u8>(), 0..64),
        qos_bits in 0u8..3,
        retain in proptest::bool::ANY,
        dup in proptest::bool::ANY,
        pid in 1u16..=65535,
    ) {
        let qos = QoS::from_bits(qos_bits).unwrap();
        // DUP is only meaningful (and legal) for QoS > 0.
        let dup = dup && qos != QoS::AtMostOnce;
        let version = ProtocolVersion::V311;
        let p = Packet::Publish(Publish {
            topic: TopicName::new(&topic).unwrap(),
            packet_id: if qos == QoS::AtMostOnce { None } else { Some(PacketId(pid)) },
            qos,
            dup,
            retain,
            payload: Bytes::from(payload),
            props: Properties::new(),
        });
        let mut buf = BytesMut::new();
        encode_packet(&p, version, &mut buf).unwrap();
        let mut codec = MqttCodec::with_default_limit(version);
        let out = codec.decode(&mut buf).unwrap().unwrap();
        match (p, out) {
            (Packet::Publish(a), Packet::Publish(b)) => {
                prop_assert_eq!(a.topic.as_str(), b.topic.as_str());
                prop_assert_eq!(a.qos, b.qos);
                prop_assert_eq!(a.retain, b.retain);
                prop_assert_eq!(a.dup, b.dup);
                prop_assert_eq!(a.payload, b.payload);
                if qos != QoS::AtMostOnce {
                    prop_assert_eq!(a.packet_id.map(|x| x.get()), b.packet_id.map(|x| x.get()));
                }
            }
            _ => panic!("variant mismatch"),
        }
    }

    /// Robustness (**arbitrary bytes** must not panic): feed random byte strings to
    /// v3/v5 decoders; Ok(None) (partial), Ok(Some), or Err (malformed) are all valid.
    /// Baseline: reject malformed input without out-of-bounds reads or indexing panics.
    #[test]
    fn decode_never_panics_on_arbitrary_bytes(
        bytes in proptest::collection::vec(any::<u8>(), 0..4096),
        is_v5 in proptest::bool::ANY,
    ) {
        let version = if is_v5 { ProtocolVersion::V5 } else { ProtocolVersion::V311 };
        let mut buf = BytesMut::from(bytes.as_slice());
        let mut codec = MqttCodec::with_default_limit(version);
        let _ = codec.decode(&mut buf); // Must not panic (Ok/Err both valid).
    }
}
