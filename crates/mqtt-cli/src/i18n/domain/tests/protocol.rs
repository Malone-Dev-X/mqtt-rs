use super::bilingual;
use mqtt_proto::{MalformedErrorDetail as M, PropertyId, ProtoError, ProtocolErrorDetail as P};

#[test]
fn every_protocol_error_variant_is_localized() {
    for error in [
        ProtoError::WildcardInTopicName("a/#".into()),
        ProtoError::InvalidTopicLayer("on".into()),
        ProtoError::InvalidHashPosition("a/#/b".into()),
        ProtoError::InvalidUtf8,
        ProtoError::StringTooLong,
        ProtoError::MalformedVarint,
        ProtoError::ZeroPacketId,
        ProtoError::UnsupportedProtocol {
            name: "mqtt".into(),
            level: 6,
        },
        ProtoError::LegacyMqtt31Rejected,
        ProtoError::ReasonNotAllowed {
            code: 0x8F,
            kind: "PUBLISH",
        },
        ProtoError::PropertyNotAllowed(PropertyId::PayloadFormatIndicator),
        ProtoError::DuplicateProperty(PropertyId::ContentType),
        ProtoError::MalformedProperty(PropertyId::ReceiveMaximum),
        ProtoError::ProtocolError(P::TopicLayerLimitExceeded),
        ProtoError::ProtocolError(P::TopicFilterLayerLimitExceeded),
        ProtoError::ProtocolError(P::PublishQosReserved),
        ProtoError::ProtocolError(P::InvalidQosValue),
        ProtoError::ProtocolError(P::NoSubscriptionPacketId),
        ProtoError::Malformed(M::UnreachableQosBits),
        ProtoError::Malformed(M::PublishQosReserved),
        ProtoError::Malformed(M::UnknownPacketType),
        ProtoError::Malformed(M::UnknownPropertyId),
        ProtoError::Malformed(M::PayloadFormatIndicatorOutOfRange),
        ProtoError::Malformed(M::ConnectReservedFlag),
        ProtoError::Malformed(M::ConnectPasswordWithoutUsername),
        ProtoError::Malformed(M::ConnectWillFlagsWithoutWill),
        ProtoError::Malformed(M::ConnackReservedFlags),
        ProtoError::Malformed(M::ConnackSessionPresentWithError),
        ProtoError::Malformed(M::ConnackReasonCode),
        ProtoError::Malformed(M::SubscribeReservedBits),
        ProtoError::Malformed(M::UnknownSubackReasonCode),
        ProtoError::Malformed(M::SubackReasonCodeOutOfRange),
        ProtoError::Malformed(M::SubackEntryCountMismatch),
        ProtoError::Malformed(M::UnsubackEntryCountMismatch),
        ProtoError::Malformed(M::AuthV5Only),
        ProtoError::Malformed(M::PublishPacketIdRequired),
        ProtoError::Malformed(M::PublishDupWithQos0),
        ProtoError::Malformed(M::TrailingPacketData),
        ProtoError::Malformed(M::EmptySubscriptionPayload),
        ProtoError::Malformed(M::InvalidSubscriptionOptions),
        ProtoError::ClientIdNotValid,
    ] {
        bilingual(&error, "", "");
    }
}

#[test]
fn representative_protocol_messages_match_both_languages() {
    bilingual(&ProtoError::InvalidUtf8, "UTF-8", "UTF-8");
    bilingual(
        &ProtoError::UnsupportedProtocol {
            name: "mqtt".into(),
            level: 6,
        },
        "mqtt/6",
        "mqtt/6",
    );
    bilingual(&ProtoError::Malformed(M::PublishDupWithQos0), "DUP", "DUP");
    bilingual(
        &ProtoError::Malformed(M::ConnectWillFlagsWithoutWill),
        "Will",
        "遗嘱",
    );
    bilingual(
        &ProtoError::ProtocolError(P::TopicLayerLimitExceeded),
        "Topic layer limit",
        "主题层数超过上限",
    );
}
