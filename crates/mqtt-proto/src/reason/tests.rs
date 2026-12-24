#![allow(clippy::unwrap_used, clippy::panic)]
use super::*;
use crate::PacketKind;

/// All defined (value, variant) pairs cover every `from_u8` match arm.
const DEFINED: &[(u8, ReasonCode)] = &[
    (0x00, ReasonCode::Success),
    (0x01, ReasonCode::GrantedQoS1),
    (0x02, ReasonCode::GrantedQoS2),
    (0x04, ReasonCode::DisconnectWithWill),
    (0x10, ReasonCode::NoMatchingSubscribers),
    (0x11, ReasonCode::NoSubscriptionExisted),
    (0x18, ReasonCode::ContinueAuthentication),
    (0x19, ReasonCode::Reauthenticate),
    (0x80, ReasonCode::UnspecifiedError),
    (0x81, ReasonCode::MalformedPacket),
    (0x82, ReasonCode::ProtocolError),
    (0x83, ReasonCode::ImplementationSpecificError),
    (0x84, ReasonCode::UnsupportedProtocolVersion),
    (0x85, ReasonCode::ClientIdNotValid),
    (0x86, ReasonCode::BadUserNamePassword),
    (0x87, ReasonCode::NotAuthorized),
    (0x88, ReasonCode::ServerUnavailable),
    (0x89, ReasonCode::ServerBusy),
    (0x8A, ReasonCode::Banned),
    (0x8B, ReasonCode::ServerShuttingDown),
    (0x8C, ReasonCode::BadAuthenticationMethod),
    (0x8D, ReasonCode::KeepAliveTimeout),
    (0x8E, ReasonCode::SessionTakenOver),
    (0x8F, ReasonCode::TopicFilterInvalid),
    (0x90, ReasonCode::TopicNameInvalid),
    (0x91, ReasonCode::PacketIdInUse),
    (0x92, ReasonCode::PacketIdNotFound),
    (0x93, ReasonCode::ReceiveMaximumExceeded),
    (0x94, ReasonCode::TopicAliasInvalid),
    (0x95, ReasonCode::PacketTooLarge),
    (0x96, ReasonCode::MessageRateTooHigh),
    (0x97, ReasonCode::QuotaExceeded),
    (0x98, ReasonCode::AdministrativeAction),
    (0x99, ReasonCode::PayloadFormatInvalid),
    (0x9A, ReasonCode::RetainNotSupported),
    (0x9B, ReasonCode::QoSNotSupported),
    (0x9C, ReasonCode::UseAnotherServer),
    (0x9D, ReasonCode::ServerMoved),
    (0x9E, ReasonCode::SharedSubscriptionsNotSupported),
    (0x9F, ReasonCode::ConnectionRateExceeded),
    (0xA0, ReasonCode::MaximumConnectTime),
    (0xA1, ReasonCode::SubscriptionIdsNotSupported),
    (0xA2, ReasonCode::WildcardSubscriptionsNotSupported),
];

#[test]
fn from_u8_covers_every_defined_code() {
    for (v, c) in DEFINED {
        assert_eq!(ReasonCode::from_u8(*v), Ok(*c), "from_u8(0x{v:02x})");
    }
    for code in [0x03, 0x05, 0x12, 0x14, 0xff] {
        assert!(
            matches!(ReasonCode::from_u8(code), Err(ProtoError::ReasonNotAllowed { code: raw, .. }) if raw == code)
        );
    }
}

#[test]
fn validate_for_each_kind_valid_and_invalid() {
    use PacketKind::*;
    // At least one valid code per type (its match arm and Ok branch).
    assert!(ReasonCode::Success.validate_for(Puback).is_ok());
    assert!(ReasonCode::Success.validate_for(Pubrec).is_ok());
    assert!(ReasonCode::Success.validate_for(Pubrel).is_ok());
    assert!(ReasonCode::Success.validate_for(Pubcomp).is_ok());
    assert!(ReasonCode::GrantedQoS1.validate_for(Suback).is_ok());
    assert!(
        ReasonCode::NoSubscriptionExisted
            .validate_for(Unsuback)
            .is_ok()
    );
    assert!(
        ReasonCode::ServerShuttingDown
            .validate_for(Connack)
            .is_err()
    );
    assert!(ReasonCode::Success.validate_for(Disconnect).is_ok());
    assert!(ReasonCode::Success.validate_for(Auth).is_ok());
    // At least one invalid code per type (Err branch).
    assert!(
        ReasonCode::NoSubscriptionExisted
            .validate_for(Puback)
            .is_err()
    ); // 0x11 is outside the Puback set.
    assert!(ReasonCode::PacketIdNotFound.validate_for(Pubrel).is_ok()); // 0x92 is valid.
    assert!(
        ReasonCode::NoMatchingSubscribers
            .validate_for(Pubrel)
            .is_err()
    ); // 0x10 is outside the Pubrel set.
    assert!(ReasonCode::QuotaExceeded.validate_for(Suback).is_ok()); // 0x97
    assert!(ReasonCode::PacketTooLarge.validate_for(Suback).is_err()); // 0x95 is outside the Suback set.
    assert!(
        ReasonCode::NoSubscriptionExisted
            .validate_for(Unsuback)
            .is_ok()
    ); // 0x11
    assert!(ReasonCode::KeepAliveTimeout.validate_for(Connack).is_err()); // 0x8D is outside the Connack set.
    assert!(ReasonCode::Reauthenticate.validate_for(Auth).is_ok()); // 0x19
    assert!(ReasonCode::MalformedPacket.validate_for(Auth).is_err()); // 0x81 is outside the Auth set.
    // Default type (0x00 only), represented by Publish / Pingreq.
    assert!(ReasonCode::Success.validate_for(Publish).is_ok());
    assert!(ReasonCode::GrantedQoS1.validate_for(Publish).is_err()); // Reject any value other than 0x00.
}
