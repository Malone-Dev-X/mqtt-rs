#![allow(clippy::unwrap_used, clippy::panic)]
use super::*;
use crate::ProtoError;
use crate::ProtocolVersion;
use crate::packet::{Auth, Connack, Disconnect, Packet};
use crate::reason::ReasonCode;
use alloc::vec::Vec;

/// One sample per `Property` variant covers every `Property::id()` arm and `PropertyId::from_u8`.
fn all_property_variants() -> Vec<Property> {
    let up = super::UserProperty::new("k", "v").unwrap();
    vec![
        Property::PayloadFormatIndicator(true),
        Property::MessageExpiryInterval(60),
        Property::ContentType("t/json".into()),
        Property::ResponseTopic("resp/t".into()),
        Property::CorrelationData(bytes::Bytes::from_static(b"corr")),
        Property::SubscriptionIdentifier(7),
        Property::SessionExpiryInterval(300),
        Property::AssignedClientIdentifier("srv-cli".into()),
        Property::ServerKeepAlive(40),
        Property::AuthenticationMethod("scram".into()),
        Property::AuthenticationData(bytes::Bytes::from_static(b"auth")),
        Property::RequestProblemInformation(true),
        Property::WillDelayInterval(15),
        Property::RequestResponseInformation(true),
        Property::ResponseInformation("info".into()),
        Property::ServerReference("other:1883".into()),
        Property::ReasonString("note".into()),
        Property::ReceiveMaximum(64),
        Property::TopicAliasMaximum(8),
        Property::TopicAlias(3),
        Property::MaximumQoS(1),
        Property::RetainAvailable(true),
        Property::UserProp(up),
        Property::MaximumPacketSize(1024),
        Property::WildcardSubscriptionAvailable(true),
        Property::SubscriptionIdentifierAvailable(true),
        Property::SharedSubscriptionAvailable(true),
    ]
}

#[test]
fn property_id_roundtrip_per_variant() {
    for p in all_property_variants() {
        let id = p.id();
        // Each variant's ID matches its identifier and round-trips through from_u8.
        let raw = id as u8;
        assert_eq!(
            PropertyId::from_u8(raw),
            Some(id),
            "round-trip failed for 0x{raw:02x}"
        );
    }
}

#[test]
fn property_id_from_u8_unknown() {
    // 0x00 / undefined IDs: None.
    assert_eq!(PropertyId::from_u8(0x00), None);
    assert_eq!(PropertyId::from_u8(0x04), None);
    assert_eq!(PropertyId::from_u8(0xFF), None);
    assert_eq!(PropertyId::from_u8(0x26), Some(PropertyId::UserProperty));
}

#[test]
fn property_id_classifiers() {
    // is_utf8
    assert!(PropertyId::ContentType.is_utf8());
    assert!(PropertyId::ResponseTopic.is_utf8());
    assert!(PropertyId::AssignedClientIdentifier.is_utf8());
    assert!(PropertyId::AuthenticationMethod.is_utf8());
    assert!(PropertyId::ResponseInformation.is_utf8());
    assert!(PropertyId::ServerReference.is_utf8());
    assert!(PropertyId::ReasonString.is_utf8());
    assert!(!PropertyId::ContentType.is_binary());
    assert!(!PropertyId::ReceiveMaximum.is_utf8());
    // is_binary
    assert!(PropertyId::CorrelationData.is_binary());
    assert!(PropertyId::AuthenticationData.is_binary());
    assert!(!PropertyId::MessageExpiryInterval.is_binary());
    // allows_multiple (User Property / Subscription Identifier)
    assert!(PropertyId::UserProperty.allows_multiple());
    assert!(PropertyId::SubscriptionIdentifier.allows_multiple());
    assert!(!PropertyId::ReceiveMaximum.allows_multiple());
}

#[test]
fn user_property_utf8_validation() {
    assert!(super::UserProperty::new("k", "v").is_ok());
    // Reject U+0000.
    assert!(super::UserProperty::new("k", "v\u{0000}").is_err());
    assert!(super::UserProperty::new("k\u{0000}", "v").is_err());
}

mod collection;
mod length;
mod validation;
