//! Validate publication topics, subscription filters, and QoS levels.

use mqtt_proto::qos::QoS;
use mqtt_proto::topic::{TopicFilter, TopicName};

use crate::error::CliError;

/// Parse QoS "0", "1", or "2".
///
/// # Errors
/// Return [`CliError::Usage`] for invalid or out-of-range values.
pub fn parse_qos(text: &str) -> Result<QoS, CliError> {
    let n: u8 = text
        .parse()
        .map_err(|_| CliError::Usage(crate::i18n::detail("cli-invalid-qos", text)))?;
    QoS::parse_strict(n).map_err(|_| CliError::Usage(crate::i18n::detail("cli-invalid-qos", text)))
}

/// Parse a publication topic; wildcards are forbidden.
///
/// # Errors
/// Return [`CliError::Topic`] for an invalid topic.
pub fn parse_topic(text: &str) -> Result<TopicName, CliError> {
    TopicName::new(text).map_err(CliError::Topic)
}

/// Parse a subscription filter.
///
/// # Errors
/// Return [`CliError::Filter`] for an invalid filter.
pub fn parse_filter(text: &str) -> Result<TopicFilter, CliError> {
    TopicFilter::new(text).map_err(CliError::Filter)
}

#[cfg(test)]
mod tests;
