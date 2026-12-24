//! Common validation for topic depth, UTF-8, and related values.

use crate::error::ProtoError;

/// Default topic depth limit (64).
pub const MAX_TOPIC_LEVELS: usize = 64;

/// Strict UTF-8 validation: forbid U+0000 and values longer than the two-byte length field
/// and return the validated string so callers do not re-parse the same bytes.
pub fn checked_str(raw: &[u8]) -> Result<&str, ProtoError> {
    let s = core::str::from_utf8(raw).map_err(|_| ProtoError::InvalidUtf8)?;
    if s.contains('\u{0000}') {
        return Err(ProtoError::InvalidUtf8);
    }
    if raw.len() > u16::MAX as usize {
        return Err(ProtoError::StringTooLong);
    }
    Ok(s)
}

/// Strict UTF-8 validation: forbid U+0000 and invalid code points.
pub fn validate_utf8_string(raw: &[u8]) -> Result<(), ProtoError> {
    checked_str(raw).map(|_| ())
}
