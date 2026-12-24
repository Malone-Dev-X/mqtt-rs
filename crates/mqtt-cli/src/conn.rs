//! Bounded connection waiting for one-shot CLI commands.

use std::time::Duration;

use mqtt_client::ClientEvent;
use tokio::time::timeout;

use crate::error::CliError;

/// Wait for the first engine event to confirm a connection.
///
/// Client::connect starts a background driver with exponential reconnection.
/// One-shot commands bound the wait for Connected to avoid waiting indefinitely.
///
/// # Errors
/// Return [`CliError::Connect`] on timeout, disconnection, or channel closure.
pub async fn wait_connected(
    events: &mut mqtt_client::EventReceiver,
    secs: u64,
) -> Result<(), CliError> {
    let first = timeout(Duration::from_secs(secs), events.recv())
        .await
        .map_err(|_| {
            CliError::Connect(crate::i18n::detail(
                "cli-connect-timeout",
                &secs.to_string(),
            ))
        })?
        .ok_or_else(|| CliError::Connect(crate::i18n::t("cli-channel-closed")))?;
    match first {
        ClientEvent::Connected => Ok(()),
        ClientEvent::ConnectFailed(failure) => Err(CliError::Connect(crate::i18n::detail(
            "cli-connect-error",
            &failure.detail,
        ))),
        _ => Err(CliError::Connect(crate::i18n::t("cli-connect-unavailable"))),
    }
}
