//! Property construction and protocol-version parsing (pure logic, no pyo3).
//!
//! Responsibility: convert Python (key, value) lists to mqtt-proto Properties
//! and parse protocol-version strings.

use mqtt_proto::ProtocolVersion;
use mqtt_proto::properties::Properties;

/// Build v5 User Properties from a Python [(key, value), ...] list.
/// Delegate to [`Properties::from_user_props`] (single source of truth).
pub fn build_props(pairs: &[(String, String)]) -> Properties {
    Properties::from_user_props(pairs)
}

/// Parse protocol-version strings ("3.1.1"→V311, "5"→V5).
pub fn parse_protocol_version(s: &str) -> Result<ProtocolVersion, String> {
    match s {
        // Level numbers and dotted names match Paho (MQTTv31 = legacy 3.1; MQTTv311 = 3.1.1):
        //   "3"/"3.1" -> V31; "3.1.1"/"4" -> V311; "5"/"5.0" -> V5.
        "3" | "3.1" => Ok(ProtocolVersion::V31),
        "3.1.1" | "4" => Ok(ProtocolVersion::V311),
        "5" | "5.0" => Ok(ProtocolVersion::V5),
        other => Err(format!(
            "unsupported protocol version {other:?}; use \"3\"/\"3.1\" (legacy 3.1) / \"3.1.1\"/\"4\" / \"5\"/\"5.0\""
        )),
    }
}

/// Extract User Properties from Properties.
pub fn user_props(p: &Properties) -> Vec<(String, String)> {
    p.iter()
        .filter_map(|prop| match prop {
            mqtt_proto::properties::Property::UserProp(up) => {
                Some((up.key.clone(), up.value.clone()))
            }
            _ => None,
        })
        .collect()
}
