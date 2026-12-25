//! CLI diagnostics with explicit exit codes and typed domain errors.

use crate::exit;
mod diagnostic;

/// CLI failures rendered through miette on stderr.
#[derive(Debug, thiserror::Error)]
pub enum CliError {
    /// Invalid URI.
    Uri(#[source] mqtt_transport::TransportError),
    /// Invalid publication topic.
    Topic(#[source] mqtt_proto::error::ProtoError),
    /// Invalid subscription filter.
    Filter(#[source] mqtt_proto::error::ProtoError),
    /// Usage error.
    Usage(String),
    /// Connection failure.
    Connect(String),
    /// Broker failure.
    Broker(#[from] mqtt_broker::BrokerError),
    /// Broker configuration or storage initialization failed before listener startup.
    BrokerStartup(#[source] mqtt_broker::BrokerError),
    /// Client failure.
    Client(#[from] mqtt_client::ClientError),
    Rejected(mqtt_proto::ReasonCode),
    /// Broker rejected the publication.
    PublishRejected {
        reason: mqtt_proto::ReasonCode,
        reason_string: Option<String>,
    },
    /// Publication acknowledgment was not received by the configured deadline.
    PublishAckTimeout {
        seconds: u64,
    },
    /// Client event stream closed before publication acknowledgment.
    PublishEventStreamClosed,
    Property(#[source] mqtt_proto::error::ProtoError),
    /// Runtime initialization failed.
    Runtime(#[source] std::io::Error),
    Worker {
        index: usize,
        status: std::process::ExitStatus,
    },
    Output(#[source] std::io::Error),
    /// General I/O or runtime failure.
    General(String),
}

impl std::fmt::Display for CliError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use crate::i18n::{detail, domain};
        let message = match self {
            Self::Uri(e) => domain::transport(e),
            Self::Topic(e) => detail("cli-topic-error", &domain::proto(e)),
            Self::Filter(e) => detail("cli-filter-error", &domain::proto(e)),
            Self::Usage(s) | Self::General(s) => mqtt_i18n::sanitize_diagnostic(s),
            Self::Connect(s) => detail("cli-connect-error", s),
            Self::Broker(e) | Self::BrokerStartup(e) => domain::broker(e),
            Self::Client(e) => domain::client(e),
            Self::Rejected(reason) => detail("cli-client-rejected", &format!("{reason:?}")),
            Self::PublishRejected {
                reason,
                reason_string,
            } => detail(
                "cli-publish-rejected",
                &format!(
                    "0x{:02X}{}",
                    *reason as u8,
                    reason_string
                        .as_ref()
                        .map_or_else(String::new, |text| format!("; {text}"))
                ),
            ),
            Self::PublishAckTimeout { seconds } => {
                detail("cli-publish-ack-timeout", &seconds.to_string())
            }
            Self::PublishEventStreamClosed => detail("cli-publish-events-closed", ""),
            Self::Property(e) => domain::proto(e),
            Self::Runtime(e) => detail("cli-runtime-error", &e.to_string()),
            Self::Worker { index, status } => {
                detail("cli-process-error", &format!("{index}: {status}"))
            }
            Self::Output(e) => detail("cli-output-error", &e.to_string()),
        };
        f.write_str(&message)
    }
}

impl CliError {
    /// Map a failure to the stable CLI exit-code contract.
    #[must_use]
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Worker { status, .. } => match status.code() {
                Some(code @ 2..=4) => code as u8,
                _ => exit::GENERAL,
            },
            Self::Output(_) => exit::GENERAL,
            Self::Usage(_) | Self::Property(_) => exit::USAGE,
            Self::Client(
                mqtt_client::ClientError::SubscriptionRejected { .. }
                | mqtt_client::ClientError::UnsubscriptionRejected { .. }
                | mqtt_client::ClientError::Rejected { .. }
                | mqtt_client::ClientError::ReauthenticationRejected { .. }
                | mqtt_client::ClientError::ProtocolViolation
                | mqtt_client::ClientError::Proto(_),
            ) => exit::PROTOCOL,
            Self::Uri(_)
            | Self::Connect(_)
            | Self::Broker(_)
            | Self::Client(_)
            | Self::PublishAckTimeout { .. }
            | Self::PublishEventStreamClosed => exit::CONNECT,
            Self::Topic(_) | Self::Filter(_) | Self::Rejected(_) | Self::PublishRejected { .. } => {
                exit::PROTOCOL
            }
            Self::General(_) | Self::Runtime(_) | Self::BrokerStartup(_) => exit::GENERAL,
        }
    }
}

/// Preserve protocol-rejection exit codes when adapting a typed client error.
#[must_use]
pub fn from_client(e: mqtt_client::ClientError) -> CliError {
    match e {
        mqtt_client::ClientError::Rejected { reason } => CliError::Rejected(reason),
        mqtt_client::ClientError::Connect(_) => CliError::Client(e),
        other => CliError::Client(other),
    }
}

#[cfg(test)]
mod tests;
