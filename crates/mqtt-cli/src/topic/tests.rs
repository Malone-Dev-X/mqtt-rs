#![allow(clippy::unwrap_used)]
use super::*;

#[test]
fn parse_qos_accepts_valid() {
    assert_eq!(parse_qos("0").unwrap(), QoS::AtMostOnce);
    assert_eq!(parse_qos("1").unwrap(), QoS::AtLeastOnce);
    assert_eq!(parse_qos("2").unwrap(), QoS::ExactlyOnce);
}

#[test]
fn parse_qos_rejects_out_of_range() {
    // Values above 2 must fail instead of silently becoming QoS 1.
    assert!(matches!(parse_qos("3"), Err(CliError::Usage(_))));
    assert!(matches!(parse_qos("9"), Err(CliError::Usage(_))));
    assert!(matches!(parse_qos("255"), Err(CliError::Usage(_))));
    assert!(matches!(parse_qos("abc"), Err(CliError::Usage(_))));
}
