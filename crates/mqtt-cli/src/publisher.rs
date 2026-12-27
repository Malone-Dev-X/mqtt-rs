//! Publish a single message.

use mqtt_client::{Client, PublishResult};
use mqtt_proto::ProtocolVersion;
use mqtt_proto::QoS;

use crate::conn::{ClientConnection, wait_connected};
use crate::error::{CliError, from_client};
use crate::format::Format;
use crate::topic::{parse_qos, parse_topic};

#[cfg(test)]
mod tests;

mod args;
mod input;

pub use args::PubArgs;
use input::{build_properties, read_payload};

/// Publish the requested message.
///
/// # Errors
/// Return [`CliError`] for invalid payloads, connection failures, or publication errors.
pub async fn run(
    args: &PubArgs,
    connection: &ClientConnection,
    quiet: bool,
) -> Result<(), CliError> {
    let qos = parse_qos(&args.qos.to_string())?;
    if args.ack_timeout.is_some() && qos == QoS::AtMostOnce {
        return Err(CliError::Usage(crate::i18n::t("cli-ack-timeout-qos")));
    }
    let timeout = std::time::Duration::from_secs(args.ack_timeout.unwrap_or(30));
    if tokio::time::Instant::now().checked_add(timeout).is_none() {
        return Err(CliError::Usage(crate::i18n::t("cli-ack-timeout-overflow")));
    }
    let fmt: Format = args.format.parse().map_err(|e: CliError| e)?;
    let payload = read_payload(args, &fmt, quiet)?;
    let props = build_properties(&args.prop)?;
    let protocol_version = match args.protocol_version.as_str() {
        "3.1" => ProtocolVersion::V31,
        "3.1.1" => ProtocolVersion::V311,
        "5.0" => ProtocolVersion::V5,
        value => {
            return Err(CliError::Usage(crate::i18n::detail(
                "cli-invalid-protocol-version",
                value,
            )));
        }
    };
    // Publication topics must not contain wildcards.
    parse_topic(&args.topic)?;

    let cfg = connection
        .client_config(args.client_id.clone())
        .protocol_version(protocol_version);
    let (client, mut events) = Client::connect(cfg).await.map_err(from_client)?;
    wait_connected(&mut events, args.connect_timeout).await?;
    let submission =
        client.publish_properties(args.topic.clone(), payload, qos, args.retain, props);
    // A one-shot QoS 2 publisher must stay alive to send PUBREL after PUBREC.
    if qos == QoS::AtMostOnce || (qos == QoS::AtLeastOnce && !args.wait) {
        return require_sent(submission.await.map_err(from_client)?);
    }
    // One publication per client. Reconnect and replay share the submission deadline.
    tokio::time::timeout(timeout, async {
        submission.await.map_err(from_client)?;
        loop {
            let event = events
                .recv()
                .await
                .ok_or(CliError::PublishEventStreamClosed)?;
            match event {
                mqtt_client::ClientEvent::Published {
                    packet_id: Some(_), ..
                } => return Ok(()),
                mqtt_client::ClientEvent::PublishRejected {
                    reason,
                    reason_string,
                    ..
                } => {
                    return Err(CliError::PublishRejected {
                        reason,
                        reason_string,
                    });
                }
                mqtt_client::ClientEvent::ConnectFailed(failure) => {
                    return Err(CliError::Connect(crate::i18n::detail(
                        "cli-connect-error",
                        &failure.detail,
                    )));
                }
                mqtt_client::ClientEvent::Connected
                | mqtt_client::ClientEvent::Published {
                    packet_id: None, ..
                }
                | mqtt_client::ClientEvent::Disconnected { .. }
                | mqtt_client::ClientEvent::Message(_) => {}
                _ => {}
            }
        }
    })
    .await
    .map_err(|_| CliError::PublishAckTimeout {
        seconds: timeout.as_secs(),
    })?
}

fn require_sent(result: PublishResult) -> Result<(), CliError> {
    match result {
        PublishResult::Sent => Ok(()),
        PublishResult::QueuedOffline => {
            Err(CliError::Connect(crate::i18n::t("cli-offline-queued")))
        }
        _ => Err(CliError::Connect(crate::i18n::detail(
            "cli-unexpected-error",
            &format!("{result:?}"),
        ))),
    }
}
