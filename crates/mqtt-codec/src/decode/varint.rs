//! Shared MQTT variable-integer reading (Remaining Length, property length, varint fields).
//!
//! One implementation for the frame header, the body reader, and the frame-length probe:
//! at most four bytes, each carrying seven bits plus a continuation bit.

/// Outcome of reading one variable integer from the front of a byte slice.
pub(super) enum Varint {
    /// Complete value and its encoded width in bytes.
    Complete(u32, usize),
    /// Fewer than the encoded width is available; wait for more data.
    Incomplete,
    /// More than four bytes or a continuation past the fourth.
    Malformed,
}

pub(super) fn read_varint(bytes: &[u8]) -> Varint {
    let mut value: u32 = 0;
    let mut multiplier: u32 = 1;
    for (index, &byte) in bytes.iter().take(4).enumerate() {
        value += u32::from(byte & 0x7F) * multiplier;
        if byte & 0x80 == 0 {
            return Varint::Complete(value, index + 1);
        }
        multiplier *= 128;
    }
    if bytes.len() < 4 {
        Varint::Incomplete
    } else {
        Varint::Malformed
    }
}
