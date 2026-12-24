#![allow(clippy::panic, clippy::unwrap_used)]
use super::*;

#[test]
fn qos_bits_roundtrip_and_min() {
    assert_eq!(QoS::AtMostOnce.bits(), 0);
    assert_eq!(QoS::AtLeastOnce.bits(), 1);
    assert_eq!(QoS::ExactlyOnce.bits(), 2);
    for b in [0u8, 1, 2] {
        assert_eq!(QoS::from_bits(b).unwrap().bits(), b);
    }
    // QoS3 is malformed.
    assert!(QoS::from_bits(3).is_err());
    assert!(QoS::from_bits(7).is_err());
    // min in both directions.
    assert_eq!(QoS::ExactlyOnce.min(QoS::AtMostOnce), QoS::AtMostOnce);
    assert_eq!(QoS::AtMostOnce.min(QoS::ExactlyOnce), QoS::AtMostOnce);
    assert_eq!(QoS::AtLeastOnce.min(QoS::AtLeastOnce), QoS::AtLeastOnce);
    assert!(QoS::ExactlyOnce >= QoS::AtLeastOnce);
}

/// Strict parsing: accept 0/1/2, reject ≥3 (user input; avoid silent masking by from_bits).
#[test]
fn qos_parse_strict_valid_and_invalid() {
    assert_eq!(QoS::parse_strict(0).unwrap(), QoS::AtMostOnce);
    assert_eq!(QoS::parse_strict(1).unwrap(), QoS::AtLeastOnce);
    assert_eq!(QoS::parse_strict(2).unwrap(), QoS::ExactlyOnce);
    assert!(QoS::parse_strict(3).is_err());
    assert!(QoS::parse_strict(7).is_err());
}
