use bytes::{Bytes, BytesMut};
use mqtt_proto::*;
use tokio_util::codec::{Decoder, Encoder};

use crate::{
    CodecError, MqttCodec, encode_packet, encoded_packet_len, fit_optional_diagnostics,
    properties_to_bytes,
};

/// Every property variant: proto's size table (`Properties::encoded_len`) must agree with the
/// codec's actual serialization, so the two knowledge sources cannot drift.
#[test]
fn property_lengths_match_serialization_for_every_variant() {
    let props: Properties = [
        Property::PayloadFormatIndicator(true),
        Property::MessageExpiryInterval(1),
        Property::ContentType("ct".into()),
        Property::ResponseTopic("rt".into()),
        Property::CorrelationData(Bytes::from_static(b"cd")),
        Property::SubscriptionIdentifier(200),
        Property::SessionExpiryInterval(2),
        Property::AssignedClientIdentifier("aci".into()),
        Property::ServerKeepAlive(3),
        Property::AuthenticationMethod("am".into()),
        Property::AuthenticationData(Bytes::from_static(b"ad")),
        Property::RequestProblemInformation(true),
        Property::WillDelayInterval(4),
        Property::RequestResponseInformation(false),
        Property::ResponseInformation("ri".into()),
        Property::ServerReference("sr".into()),
        Property::ReasonString("rs".into()),
        Property::ReceiveMaximum(5),
        Property::TopicAliasMaximum(6),
        Property::TopicAlias(7),
        Property::MaximumQoS(1),
        Property::RetainAvailable(true),
        Property::UserProp(UserProperty::new("k", "v").unwrap()),
        Property::MaximumPacketSize(8),
        Property::WildcardSubscriptionAvailable(false),
        Property::SubscriptionIdentifierAvailable(true),
        Property::SharedSubscriptionAvailable(true),
    ]
    .into_iter()
    .collect();
    assert_eq!(props.iter().count(), 27, "one of every property variant");
    assert_eq!(
        props.encoded_len(ProtocolVersion::V5).unwrap(),
        properties_to_bytes(&props).len()
    );
    assert_eq!(props.encoded_len(ProtocolVersion::V311).unwrap(), 0);
}

#[test]
fn publish_lengths_match_serialization_at_varint_boundaries() {
    for version in [
        ProtocolVersion::V31,
        ProtocolVersion::V311,
        ProtocolVersion::V5,
    ] {
        for payload_len in [0, 121, 122, 123, 124, 16_378, 16_379, 16_380, 16_381] {
            for qos in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce] {
                let mut publish = Publish::new(
                    TopicName::new("é").unwrap(),
                    Bytes::from(vec![0; payload_len]),
                    qos,
                );
                publish.packet_id = Some(PacketId(1));
                for value_len in [0, 122, 123] {
                    publish.props = [Property::UserProp(
                        UserProperty::new("", "x".repeat(value_len)).unwrap(),
                    )]
                    .into_iter()
                    .collect();
                    let packet = Packet::Publish(publish.clone());
                    let mut bytes = BytesMut::new();
                    encode_packet(&packet, version, &mut bytes).unwrap();
                    assert_eq!(publish.encoded_len(version).unwrap(), bytes.len());
                    assert_eq!(encoded_packet_len(&packet, version).unwrap(), bytes.len());
                }
            }
        }
    }
}

#[test]
fn writer_allows_exact_fit_and_rejects_one_byte_over_atomically() {
    let props = [Property::ReasonString("detail".into())]
        .into_iter()
        .collect();
    for packet in [
        Packet::Pingreq,
        Packet::Publish(Publish::new(
            TopicName::new("t").unwrap(),
            Bytes::from_static(b"x"),
            QoS::AtMostOnce,
        )),
        Packet::Disconnect(Disconnect {
            reason: ReasonCode::UnspecifiedError,
            props,
        }),
    ] {
        let size = encoded_packet_len(&packet, ProtocolVersion::V5).unwrap();
        let mut codec = MqttCodec::new(ProtocolVersion::V5, 2);
        codec.set_outbound_max_packet_size(size as u32);
        let mut dst = BytesMut::from(&b"prefix"[..]);
        codec.encode(packet.clone(), &mut dst).unwrap();
        assert_eq!(dst.len(), 6 + size);
        codec.set_outbound_max_packet_size(size as u32 - 1);
        let before = dst.clone();
        assert!(
            matches!(codec.encode(packet, &mut dst), Err(CodecError::PacketTooLarge { size: actual, max }) if actual == size && max as usize == size - 1)
        );
        assert_eq!(dst, before);
        assert!(matches!(
            codec.decode(&mut BytesMut::from(&b"\xc0\x00"[..])),
            Ok(Some(Packet::Pingreq))
        ));
    }
}

#[test]
fn outbound_default_does_not_inherit_receive_limit() {
    let mut codec = MqttCodec::new(ProtocolVersion::V5, 1);
    codec.encode(Packet::Pingreq, &mut BytesMut::new()).unwrap();
    codec.set_outbound_max_packet_size(100);
    assert!(matches!(
        codec.decode(&mut BytesMut::from(&b"\xc0\x00"[..])),
        Err(CodecError::PacketTooLarge { size: 2, max: 1 })
    ));
}

#[test]
fn normal_disconnect_fits_a_two_byte_limit() {
    let packet = Packet::Disconnect(Disconnect {
        reason: ReasonCode::Success,
        props: Properties::new(),
    });
    assert_eq!(encoded_packet_len(&packet, ProtocolVersion::V5).unwrap(), 2);
    let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
    codec.set_outbound_max_packet_size(2);
    let mut dst = BytesMut::new();
    codec.encode(packet, &mut dst).unwrap();
    assert_eq!(&dst[..], b"\xe0\x00");
}

#[test]
fn remaining_length_is_checked_before_narrowing() {
    assert_eq!(
        crate::encode::checked_packet_len(268_435_455).unwrap(),
        268_435_460
    );
    assert!(matches!(
        crate::encode::checked_packet_len(268_435_456),
        Err(CodecError::MalformedRemainingLength)
    ));
    assert!(matches!(
        crate::encode::checked_packet_len(usize::MAX),
        Err(CodecError::MalformedRemainingLength)
    ));
}

fn diagnostics() -> Properties {
    [
        Property::ReasonString("large detail".into()),
        Property::UserProp(UserProperty::new("key", "value").unwrap()),
    ]
    .into_iter()
    .collect()
}

#[test]
fn trimming_preserves_mandatory_reasons_entries_and_authentication_data() {
    let packet = Packet::Suback(Suback {
        packet_id: PacketId(9),
        entries: vec![
            SubackEntry {
                reason: ReasonCode::Success,
            },
            SubackEntry {
                reason: ReasonCode::NotAuthorized,
            },
        ],
        props: diagnostics(),
    });
    let fitted = fit_optional_diagnostics(packet, ProtocolVersion::V5, 7).unwrap();
    assert!(
        matches!(fitted, Packet::Suback(ref ack) if ack.packet_id == PacketId(9) && ack.entries.len() == 2 && ack.entries[1].reason == ReasonCode::NotAuthorized && ack.props.is_empty())
    );
    assert_eq!(encoded_packet_len(&fitted, ProtocolVersion::V5).unwrap(), 7);
    assert!(matches!(
        fit_optional_diagnostics(fitted, ProtocolVersion::V5, 6),
        Err(CodecError::PacketTooLarge { size: 7, max: 6 })
    ));

    let mut props = diagnostics();
    props
        .insert(Property::AuthenticationMethod("method".into()))
        .unwrap();
    let auth = Packet::Auth(Auth {
        reason: ReasonCode::ContinueAuthentication,
        props,
        data: Bytes::from_static(b"proof"),
    });
    let fitted = fit_optional_diagnostics(auth, ProtocolVersion::V5, 21).unwrap();
    assert!(
        matches!(fitted, Packet::Auth(ref a) if a.reason == ReasonCode::ContinueAuthentication && a.data.as_ref() == b"proof" && a.props.get(PropertyId::AuthenticationMethod).is_some())
    );
    assert!(fit_optional_diagnostics(fitted, ProtocolVersion::V5, 20).is_err());
}

#[test]
fn publish_content_and_mandatory_diagnostic_fields_are_never_trimmed() {
    let mut publish = Publish::new(
        TopicName::new("t").unwrap(),
        Bytes::from_static(b"data"),
        QoS::AtMostOnce,
    );
    publish.props = [Property::UserProp(
        UserProperty::new("key", "value").unwrap(),
    )]
    .into_iter()
    .collect();
    assert!(fit_optional_diagnostics(Packet::Publish(publish), ProtocolVersion::V5, 10).is_err());
    let disconnect = Packet::Disconnect(Disconnect {
        reason: ReasonCode::PacketTooLarge,
        props: diagnostics(),
    });
    let fitted = fit_optional_diagnostics(disconnect, ProtocolVersion::V5, 3).unwrap();
    assert!(matches!(fitted, Packet::Disconnect(ref d) if d.reason == ReasonCode::PacketTooLarge));
    let mut codec = MqttCodec::with_default_limit(ProtocolVersion::V5);
    codec.set_outbound_max_packet_size(2);
    let mut dst = BytesMut::from(&b"prefix"[..]);
    assert!(codec.encode(fitted, &mut dst).is_err());
    assert_eq!(&dst[..], b"prefix");
}
