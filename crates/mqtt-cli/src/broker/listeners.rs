//! Listener construction and TLS material loading.

use mqtt_transport::{ListenerConfig, MqttUri, Scheme};
use tokio::net::TcpListener;

use crate::error::CliError;

/// Bind every configured listener, returning tasks that accept connections.
pub(crate) async fn bind_listeners(
    listen: &[String],
    tls: &TlsMaterial,
    shared: std::sync::Arc<mqtt_broker::BrokerShared>,
) -> Result<Vec<tokio::task::JoinHandle<Result<(), mqtt_broker::BrokerError>>>, CliError> {
    let mut listeners = Vec::new();
    for l in listen {
        let uri = MqttUri::parse(l).map_err(CliError::Uri)?;
        match uri.scheme {
            Scheme::Tcp => {
                let addr = uri.socket_addr();
                let tcp = TcpListener::bind(&addr).await.map_err(|e| {
                    CliError::Connect(crate::i18n::detail(
                        "cli-bind-error",
                        &format!("{addr}: {e}"),
                    ))
                })?;
                crate::i18n::status(&crate::i18n::detail("cli-listening", l));
                listeners.push(tokio::spawn(mqtt_broker::accept_loop(tcp, shared.clone())));
            }
            Scheme::Tls => {
                let listener = mqtt_transport::listen(&uri, &tls.listener_config()?)
                    .await
                    .map_err(|e| CliError::Connect(crate::i18n::domain::transport(&e)))?;
                crate::i18n::status(&crate::i18n::detail("cli-listening", &format!("{l} (TLS)")));
                listeners.push(tokio::spawn(mqtt_broker::accept_loop_tls(
                    listener,
                    shared.clone(),
                )));
            }
            Scheme::Ws | Scheme::Wss => {
                // WebSocket listeners validate the MQTT subprotocol and bridge binary frames.
                // WSS requires TLS material; WS uses plaintext.
                let listener_cfg = if uri.scheme.is_tls() {
                    tls.listener_config()?
                } else {
                    ListenerConfig::default()
                };
                let listener = mqtt_transport::listen(&uri, &listener_cfg)
                    .await
                    .map_err(|e| CliError::Connect(crate::i18n::domain::transport(&e)))?;
                crate::i18n::status(&crate::i18n::detail(
                    "cli-listening",
                    &format!("{l} (WebSocket)"),
                ));
                listeners.push(tokio::spawn(mqtt_broker::accept_loop_tls(
                    listener,
                    shared.clone(),
                )));
            }
        }
    }
    Ok(listeners)
}

/// Server certificate, private key, and optional mTLS client CA paths from the CLI.
#[derive(Debug, Clone, Default)]
pub(crate) struct TlsMaterial {
    pub cert: Option<String>,
    pub key: Option<String>,
    pub client_ca: Option<String>,
}

impl TlsMaterial {
    /// Read the PEM files into a transport listener configuration.
    pub(crate) fn listener_config(&self) -> Result<ListenerConfig, CliError> {
        let Some(c) = &self.cert else {
            return Err(CliError::Usage(crate::i18n::detail(
                "cli-tls-required",
                "--tls-cert",
            )));
        };
        let Some(k) = &self.key else {
            return Err(CliError::Usage(crate::i18n::detail(
                "cli-tls-required",
                "--tls-key",
            )));
        };
        let cert_pem = read_material(c)?;
        let key_pem = read_material(k)?;
        let client_ca_pem = self.client_ca.as_deref().map(read_material).transpose()?;
        Ok(ListenerConfig {
            cert_pem: Some(cert_pem),
            key_pem: Some(key_pem),
            client_ca_pem,
        })
    }
}

/// Read one PEM file, naming the path in the diagnostic on failure.
fn read_material(path: &str) -> Result<Vec<u8>, CliError> {
    std::fs::read(path).map_err(|e| {
        CliError::Connect(crate::i18n::detail(
            "cli-read-error",
            &format!("{path}: {e}"),
        ))
    })
}
