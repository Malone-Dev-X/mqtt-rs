//! MQTT Quality of Service levels and strict parsing.

use crate::error::{MalformedErrorDetail, ProtoError, ProtocolErrorDetail};

/// QoS 0 (at most once) / 1 (at least once) / 2 (exactly once). QoS 3 is malformed (close connection).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
#[non_exhaustive]
pub enum QoS {
    /// At most once delivery (QoS 0).
    #[default]
    AtMostOnce = 0,
    /// At least once delivery (QoS 1).
    AtLeastOnce = 1,
    /// Exactly once delivery (QoS 2).
    ExactlyOnce = 2,
}

impl QoS {
    /// Construct from the two-bit QoS field; 3 is invalid (close on PUBLISH QoS=3).
    pub fn from_bits(bits: u8) -> Result<Self, ProtoError> {
        match bits & 0b11 {
            0 => Ok(Self::AtMostOnce),
            1 => Ok(Self::AtLeastOnce),
            2 => Ok(Self::ExactlyOnce),
            3 => Err(ProtoError::ProtocolError(
                ProtocolErrorDetail::PublishQosReserved,
            )),
            _ => Err(ProtoError::Malformed(
                MalformedErrorDetail::UnreachableQosBits,
            )),
        }
    }

    /// Strict parsing: accept `0`/`1`/`2`, reject `3` and above (close on QoS=3).
    /// For user input (CLI `--qos`, Python arguments), avoiding silent masking by `from_bits`.
    pub fn parse_strict(v: u8) -> Result<Self, ProtoError> {
        match v {
            0 => Ok(Self::AtMostOnce),
            1 => Ok(Self::AtLeastOnce),
            2 => Ok(Self::ExactlyOnce),
            _ => Err(ProtoError::ProtocolError(
                ProtocolErrorDetail::InvalidQosValue,
            )),
        }
    }

    /// Delivery QoS = min(publish QoS, subscription QoS).
    pub fn min(self, other: Self) -> Self {
        if self <= other { self } else { other }
    }

    /// Underlying two-bit value (for fixed-header and subscription-option encoding).
    #[must_use]
    pub const fn bits(self) -> u8 {
        self as u8
    }
}

#[cfg(test)]
mod tests;
