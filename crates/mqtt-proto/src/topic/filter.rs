use alloc::borrow::ToOwned;
use alloc::string::String;
use alloc::vec::Vec;
use bytes::Bytes;

use super::TopicName;
use crate::error::{ProtoError, ProtocolErrorDetail};
use crate::validate::{MAX_TOPIC_LEVELS, checked_str};

/// Subscription filter (`+`/`#` supported). Depth and wildcard positions validated on construction.
///
/// The text is the single source of truth: level kinds are cached, while literal segments are
/// borrowed from `text` on demand (no duplicated strings).
///
/// # Examples
///
/// ```
/// use mqtt_proto::topic::{TopicFilter, TopicName};
///
/// let filter = TopicFilter::new("sensors/+/temperature").unwrap();
/// let topic = TopicName::new("sensors/room1/temperature").unwrap();
/// assert!(filter.matches(&topic));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TopicFilter {
    text: String,
    levels: Vec<Level>,
}

/// Cached kind of one filter level; literal content lives in `TopicFilter::text`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Level {
    Literal,
    /// `+` single-level wildcard.
    Single,
    /// `#` multi-level wildcard (last or alone).
    Multi,
}

/// One parsed filter level, borrowing the filter text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TopicLevel<'a> {
    /// Literal level borrowed from the filter text.
    Literal(&'a str),
    /// `+` single-level wildcard.
    Single,
    /// `#` multi-level wildcard.
    Multi,
}

impl TopicFilter {
    /// Parse and validate a subscription filter, rejecting invalid wildcards, UTF-8, and excessive depth.
    pub fn new(s: impl AsRef<[u8]>) -> Result<Self, ProtoError> {
        let raw = s.as_ref();
        let text = checked_str(raw)?;
        if raw.is_empty() {
            return Err(ProtoError::InvalidTopicLayer(String::new()));
        }
        let segments: Vec<&[u8]> = raw.split(|&b| b == b'/').collect();
        if segments.len() > MAX_TOPIC_LEVELS {
            return Err(ProtoError::ProtocolError(
                ProtocolErrorDetail::TopicFilterLayerLimitExceeded,
            ));
        }
        let mut levels = Vec::with_capacity(segments.len());
        for (i, seg) in segments.iter().enumerate() {
            let level = match *seg {
                b"+" => Level::Single,
                b"#" => {
                    // `#` must occupy the entire final level.
                    if i + 1 != segments.len() {
                        return Err(ProtoError::InvalidHashPosition(
                            String::from_utf8_lossy(raw).into_owned(),
                        ));
                    }
                    Level::Multi
                }
                _ => {
                    if seg.contains(&b'+') || seg.contains(&b'#') {
                        return Err(ProtoError::InvalidTopicLayer(
                            String::from_utf8_lossy(raw).into_owned(),
                        ));
                    }
                    Level::Literal
                }
            };
            levels.push(level);
        }
        Ok(Self {
            text: text.to_owned(),
            levels,
        })
    }

    /// Return the filter as raw UTF-8 bytes.
    pub fn as_bytes(&self) -> &[u8] {
        self.text.as_bytes()
    }

    /// Return the filter as a string slice.
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// Number of levels in the filter.
    pub fn levels(&self) -> usize {
        self.levels.len()
    }

    /// Parsed levels, borrowing literal segments from the filter text.
    pub fn segments(&self) -> impl Iterator<Item = TopicLevel<'_>> + '_ {
        self.text
            .split('/')
            .zip(self.levels.iter().copied())
            .map(|(segment, level)| match level {
                Level::Literal => TopicLevel::Literal(segment),
                Level::Single => TopicLevel::Single,
                Level::Multi => TopicLevel::Multi,
            })
    }

    /// Whether the filter contains `#` (multi-level wildcard).
    pub fn has_multi_wildcard(&self) -> bool {
        self.levels.contains(&Level::Multi)
    }

    /// Whether the filter contains `+` (single-level wildcard).
    pub fn has_single_wildcard(&self) -> bool {
        self.levels.contains(&Level::Single)
    }

    /// Whether the first level is a wildcard (`+`/`#`), for `$` isolation.
    pub fn first_layer_is_wildcard(&self) -> bool {
        matches!(self.levels.first(), Some(Level::Single | Level::Multi))
    }

    /// Whether this filter matches a topic (`+`/`#`, `a/#` matches `a`, `$` isolation).
    pub fn matches(&self, topic: &TopicName) -> bool {
        // First-level wildcards do not match topics starting with `$`.
        if self.first_layer_is_wildcard() && topic.is_system() {
            return false;
        }
        let mut topic_levels = topic.as_str().split('/');
        for (segment, level) in self.text.split('/').zip(self.levels.iter()) {
            match level {
                // `#` matches this level and every remaining one (validation keeps it last).
                Level::Multi => return true,
                Level::Single => {
                    if topic_levels.next().is_none() {
                        return false;
                    }
                }
                Level::Literal => {
                    if topic_levels.next() != Some(segment) {
                        return false;
                    }
                }
            }
        }
        topic_levels.next().is_none()
    }
}

impl TryFrom<Bytes> for TopicFilter {
    type Error = ProtoError;
    fn try_from(b: Bytes) -> Result<Self, ProtoError> {
        TopicFilter::new(b.as_ref())
    }
}
