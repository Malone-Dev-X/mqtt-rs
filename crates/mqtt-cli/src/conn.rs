//! Resolved client connection settings and bounded connection waiting.

use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::Args;
use mqtt_client::{ClientConfig, ClientEvent};
use mqtt_transport::TransportConfig;
use tokio::time::timeout;

use crate::error::CliError;

const DEFAULT_CLIENT_URI: &str = "mqtt://127.0.0.1:1883";

/// Shared TLS and username options accepted by client commands.
#[derive(Debug, Clone, Default, Args)]
pub struct ClientOptions {
    /// CA certificate file.
    #[arg(long, value_name = "FILE")]
    pub ca: Option<PathBuf>,
    /// Client certificate file.
    #[arg(long, value_name = "FILE")]
    pub cert: Option<PathBuf>,
    /// Client private key file.
    #[arg(long, value_name = "FILE")]
    pub key: Option<PathBuf>,
    /// Authentication user name.
    #[arg(long, value_name = "NAME")]
    pub username: Option<String>,
}

/// Connection settings resolved from CLI options and the selected profile.
#[derive(Debug, Clone, Default)]
pub(crate) struct ClientConnection {
    uri: Option<String>,
    ca: Option<PathBuf>,
    cert: Option<PathBuf>,
    key: Option<PathBuf>,
    username: Option<String>,
    transport: TransportConfig,
}

impl ClientConnection {
    /// Resolve URI, TLS material, and username from explicit options and a profile.
    pub(crate) fn resolve(
        explicit_uri: Option<String>,
        profile: Option<&crate::config::ProfileSpec>,
        options: &ClientOptions,
    ) -> Result<Self, CliError> {
        let uri = explicit_uri.or_else(|| profile.map(|spec| spec.uri.clone()));
        let ca = options
            .ca
            .clone()
            .or_else(|| profile.and_then(|spec| spec.ca.clone()));
        let cert = options
            .cert
            .clone()
            .or_else(|| profile.and_then(|spec| spec.cert.clone()));
        let key = options
            .key
            .clone()
            .or_else(|| profile.and_then(|spec| spec.key.clone()));
        let chosen = uri.as_deref().unwrap_or(DEFAULT_CLIENT_URI);
        let username = if let Some(explicit) = &options.username {
            Some(explicit.clone())
        } else {
            profile
                .and_then(|spec| spec.username.clone())
                .filter(|_| !uri_has_userinfo(chosen))
        };
        let transport = load_transport(ca.as_deref(), cert.as_deref(), key.as_deref())?;
        Ok(Self {
            uri,
            ca,
            cert,
            key,
            username,
            transport,
        })
    }

    /// Build a client configuration for one connection.
    pub(crate) fn client_config(&self, client_id: impl Into<String>) -> ClientConfig {
        let uri = self
            .uri
            .clone()
            .unwrap_or_else(|| DEFAULT_CLIENT_URI.to_string());
        let mut config = ClientConfig::new(uri, client_id);
        config.transport_config = self.transport.clone();
        config.username = self.username.clone();
        config
    }

    /// Forward resolved connection settings to benchmark worker processes.
    pub(crate) fn append_worker_args(&self, command: &mut std::process::Command) {
        command
            .arg("-u")
            .arg(self.uri.as_deref().unwrap_or(DEFAULT_CLIENT_URI));
        if let Some(ca) = &self.ca {
            command.arg("--ca").arg(ca);
        }
        if let Some(cert) = &self.cert {
            command.arg("--cert").arg(cert);
        }
        if let Some(key) = &self.key {
            command.arg("--key").arg(key);
        }
        if let Some(username) = &self.username {
            command.arg("--username").arg(username);
        }
    }
}

fn uri_has_userinfo(uri: &str) -> bool {
    mqtt_transport::MqttUri::parse(uri)
        .is_ok_and(|parsed| parsed.username.is_some() || parsed.password.is_some())
}

fn load_transport(
    ca: Option<&Path>,
    cert: Option<&Path>,
    key: Option<&Path>,
) -> Result<TransportConfig, CliError> {
    if cert.is_some() != key.is_some() {
        return Err(CliError::Usage(crate::i18n::t("cli-client-tls-pair")));
    }
    Ok(TransportConfig {
        ca_pem: ca.map(read_material).transpose()?,
        client_cert_pem: cert.map(read_material).transpose()?,
        client_key_pem: key.map(read_material).transpose()?,
    })
}

fn read_material(path: &Path) -> Result<Vec<u8>, CliError> {
    std::fs::read(path).map_err(|error| {
        CliError::General(crate::i18n::detail(
            "cli-read-error",
            &format!("{}: {error}", path.display()),
        ))
    })
}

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

#[cfg(test)]
mod tests;
