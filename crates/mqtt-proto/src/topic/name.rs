use alloc::borrow::ToOwned;
use alloc::string::String;
use bytes::Bytes;
use core::fmt;

use crate::error::{ProtoError, ProtocolErrorDetail};
use crate::validate::{MAX_TOPIC_LEVELS, checked_str};

/// Publish topic (no wildcards). Depth and UTF-8 validated on construction; `text` is valid UTF-8.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TopicName {
    text: String,
    levels: usize,
}

impl TopicName {
    /// Parse and validate a publish topic, rejecting wildcards, invalid UTF-8, and excessive depth.
    pub fn new(s: impl AsRef<[u8]>) -> Result<Self, ProtoError> {
        let raw = s.as_ref();
        let text = checked_str(raw)?.to_owned();
        if raw.contains(&b'+') || raw.contains(&b'#') {
            return Err(ProtoError::WildcardInTopicName(
                String::from_utf8_lossy(raw).into_owned(),
            ));
        }
        let levels = count_levels(raw)?;
        if levels > MAX_TOPIC_LEVELS {
            return Err(ProtoError::ProtocolError(
                ProtocolErrorDetail::TopicLayerLimitExceeded,
            ));
        }
        Ok(Self { text, levels })
    }

    /// Construct an unchecked `TopicName` (v5 Topic Alias resolution only: replace an empty
    /// topic after alias resolution; the caller must ensure the final topic is valid).
    #[must_use]
    pub fn from_utf8_unchecked(s: impl Into<String>) -> Self {
        let text = s.into();
        let levels = text.split('/').count();
        Self { text, levels }
    }

    /// Return the topic as raw UTF-8 bytes.
    pub fn as_bytes(&self) -> &[u8] {
        self.text.as_bytes()
    }

    /// Return the topic as a string slice.
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// Return the number of `/`-separated levels.
    pub fn levels(&self) -> usize {
        self.levels
    }

    /// Whether the topic starts with `$` (immune to first-level wildcards).
    pub fn is_system(&self) -> bool {
        self.text.starts_with('$')
    }
}

impl fmt::Display for TopicName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl TryFrom<Bytes> for TopicName {
    type Error = ProtoError;
    fn try_from(b: Bytes) -> Result<Self, ProtoError> {
        TopicName::new(b.as_ref())
    }
}

/// Count topic levels; empty whole topics are invalid (except caller-handled v5 Topic Aliases).
fn count_levels(raw: &[u8]) -> Result<usize, ProtoError> {
    if raw.is_empty() {
        return Err(ProtoError::InvalidTopicLayer(String::new()));
    }
    Ok(raw.split(|&b| b == b'/').count())
}
