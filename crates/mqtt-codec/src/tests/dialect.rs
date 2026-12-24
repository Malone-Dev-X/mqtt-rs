use bytes::Bytes;
use mqtt_proto::PacketKind;
use mqtt_proto::packet::SubscribeOptions;
use mqtt_proto::qos::QoS;
use mqtt_proto::reason::ReasonCode;
use mqtt_proto::topic::TopicFilter;

use crate::CodecError;
use crate::decode::reader::Reader;
use crate::dialect::{ProtocolDialect, V3Dialect, V5Dialect};

fn filter(text: &str) -> TopicFilter {
    TopicFilter::new(text).unwrap()
}

#[test]
fn subscribe_option_dialect_rules_are_polymorphic() {
    let v3_error = V3Dialect::decode_subscribe_options(0b0000_1100, &filter("a/b"))
        .expect_err("v3 rejects extended option bits");
    assert!(matches!(
        v3_error,
        CodecError::Proto(mqtt_proto::ProtoError::Malformed(
            mqtt_proto::MalformedErrorDetail::SubscribeReservedBits
        ))
    ));

    let v5_options = V5Dialect::decode_subscribe_options(0b0000_1100, &filter("a/b"))
        .expect("v5 accepts no_local");
    assert!(v5_options.no_local);
    assert_eq!(v5_options.qos, QoS::AtMostOnce);

    let encoded = V5Dialect::encode_subscribe_options(&v5_options, &filter("a/b"))
        .expect("v5 encodes extended options");
    assert_eq!(encoded, 0b0000_1100);

    let v3_options = SubscribeOptions::new(QoS::AtLeastOnce);
    assert_eq!(
        V3Dialect::encode_subscribe_options(&v3_options, &filter("a/b")).unwrap(),
        0b0000_0001
    );
}

#[test]
fn subscribe_reason_validation_depends_on_dialect() {
    assert!(matches!(
        V3Dialect::validate_sub_reason(0x87, PacketKind::Suback),
        Err(CodecError::Proto(mqtt_proto::ProtoError::Malformed(
            mqtt_proto::MalformedErrorDetail::SubackReasonCodeOutOfRange
        )))
    ));
    assert_eq!(
        V5Dialect::validate_sub_reason(0x87, PacketKind::Suback).unwrap(),
        ReasonCode::NotAuthorized
    );
    assert_eq!(
        V3Dialect::validate_sub_reason(0x01, PacketKind::Suback).unwrap(),
        ReasonCode::GrantedQoS1
    );
}

#[test]
fn auth_decoding_is_v5_only_and_properties_are_empty_on_v3() {
    let mut v3_reader = Reader::new(Bytes::from_static(&[0x00, 0x00]));
    let v3_error = V3Dialect::decode_auth(&mut v3_reader).expect_err("v3 rejects AUTH");
    assert!(matches!(
        v3_error,
        CodecError::Proto(mqtt_proto::ProtoError::Malformed(
            mqtt_proto::MalformedErrorDetail::AuthV5Only
        ))
    ));

    let mut v5_reader = Reader::new(Bytes::from_static(&[0x00, 0x00]));
    let auth = V5Dialect::decode_auth(&mut v5_reader).expect("v5 decodes AUTH");
    assert_eq!(auth.reason, ReasonCode::Success);
    assert!(auth.props.is_empty());
    assert!(auth.data.is_empty());

    let mut empty_reader = Reader::new(Bytes::new());
    assert!(
        V3Dialect::decode_properties(&mut empty_reader)
            .expect("v3 properties are always empty")
            .is_empty()
    );
}
