//! Optional HTTP/HTTPS operations endpoint for health checks, Prometheus metrics, and
//! authenticated management endpoints.

mod http;
mod management;
mod prometheus;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use crate::broker_shared::BrokerShared;
use crate::error::BrokerError;
use crate::metrics::SnapshotRecorder;

/// Maximum concurrent operations HTTP connections; excess connections are closed immediately.
const MAX_CONCURRENT_CONNECTIONS: usize = 64;
/// Per-connection read/write deadline covering slow or stalled requests and TLS handshakes.
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);

/// Validated HTTPS server material for the operations endpoint.
#[derive(Clone)]
pub struct OpsTlsConfig {
    acceptor: tokio_rustls::TlsAcceptor,
}

impl std::fmt::Debug for OpsTlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OpsTlsConfig(<redacted>)")
    }
}

impl OpsTlsConfig {
    /// Load and validate PEM certificate and private key files for HTTPS.
    ///
    /// # Errors
    /// Return an operations error when a file cannot be read or the material is invalid.
    pub fn from_paths(
        cert_path: impl AsRef<Path>,
        key_path: impl AsRef<Path>,
    ) -> Result<Self, BrokerError> {
        let cert = std::fs::read(cert_path).map_err(|_| {
            BrokerError::Ops("unable to read operations TLS certificate".to_owned())
        })?;
        let key = std::fs::read(key_path).map_err(|_| {
            BrokerError::Ops("unable to read operations TLS private key".to_owned())
        })?;
        Self::from_pem(&cert, &key)
    }

    /// Validate PEM certificate chain and private key bytes for HTTPS.
    ///
    /// # Errors
    /// Return an operations error when the certificate or key material is invalid.
    pub fn from_pem(cert_pem: &[u8], key_pem: &[u8]) -> Result<Self, BrokerError> {
        use rustls::pki_types::PrivateKeyDer;
        use rustls::pki_types::pem::PemObject;

        let certs: Vec<_> = rustls::pki_types::CertificateDer::pem_slice_iter(cert_pem)
            .collect::<Result<_, _>>()
            .map_err(|_| BrokerError::Ops("invalid operations TLS certificate".to_owned()))?;
        if certs.is_empty() {
            return Err(BrokerError::Ops(
                "operations TLS certificate is empty".to_owned(),
            ));
        }
        let key = PrivateKeyDer::from_pem_slice(key_pem)
            .map_err(|_| BrokerError::Ops("invalid operations TLS private key".to_owned()))?;
        let provider = rustls::crypto::CryptoProvider::get_default()
            .cloned()
            .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()));
        let config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|_| BrokerError::Ops("operations TLS configuration failed".to_owned()))?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|_| BrokerError::Ops("invalid operations TLS certificate/key".to_owned()))?;
        Ok(Self {
            acceptor: tokio_rustls::TlsAcceptor::from(Arc::new(config)),
        })
    }
}

/// Options for the operations HTTP service.
#[derive(Clone, Default)]
pub struct OpsOptions {
    /// Bearer token required on every path when `Some`; management API is disabled when `None`.
    pub auth_token: Option<String>,
    /// Optional HTTPS server material; plaintext HTTP when `None`.
    pub tls: Option<OpsTlsConfig>,
}

impl std::fmt::Debug for OpsOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpsOptions")
            .field("auth_token_configured", &self.auth_token.is_some())
            .field("tls", &self.tls.is_some())
            .finish()
    }
}

/// Read and validate a bearer-token file for operations authentication.
///
/// # Errors
/// Return an operations error when the file is unreadable, empty, or contains whitespace/control
/// characters. The error never includes token contents.
pub fn load_auth_token_file(path: impl AsRef<Path>) -> Result<String, BrokerError> {
    let contents = std::fs::read_to_string(path)
        .map_err(|_| BrokerError::Ops("unable to read operations token file".to_owned()))?;
    let token = contents
        .trim_matches(|ch: char| ch.is_ascii_whitespace())
        .to_owned();
    if token.is_empty()
        || token
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err(BrokerError::Ops(
            "operations token file is empty or malformed".to_owned(),
        ));
    }
    Ok(token)
}

/// Serve operations HTTP requests until the listener fails or the task is aborted.
///
/// The caller installs a [`SnapshotRecorder`] globally to populate `/metrics` with recorded
/// `mqtt_*` series; an empty recorder handle still exposes health endpoints and `$SYS` samples.
/// This compatibility entry point is plaintext, has no bearer token, and disables the management
/// API; use [`serve_with_options`] for authentication, HTTPS, or management routes.
///
/// # Errors
/// Return the listener accept error when the listening socket fails.
pub async fn serve(
    listener: TcpListener,
    shared: Arc<BrokerShared>,
    recorder: SnapshotRecorder,
) -> std::io::Result<()> {
    serve_inner(listener, shared, recorder, OpsOptions::default())
        .await
        .map_err(|error| match error {
            BrokerError::Listen { source, .. } => source,
            other => std::io::Error::other(other.to_string()),
        })
}

/// Serve operations HTTP(S) requests with optional bearer authentication and management routes.
///
/// # Errors
/// Return a listener error when accepting connections fails.
pub async fn serve_with_options(
    listener: TcpListener,
    shared: Arc<BrokerShared>,
    recorder: SnapshotRecorder,
    options: OpsOptions,
) -> Result<(), BrokerError> {
    serve_inner(listener, shared, recorder, options).await
}

async fn serve_inner(
    listener: TcpListener,
    shared: Arc<BrokerShared>,
    recorder: SnapshotRecorder,
    options: OpsOptions,
) -> Result<(), BrokerError> {
    let slots = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNECTIONS));
    let auth_token = Arc::new(options.auth_token.map(String::into_bytes));
    let tls = options.tls.map(|config| config.acceptor);
    loop {
        let (stream, _) = listener
            .accept()
            .await
            .map_err(|source| BrokerError::Listen {
                addr: listener
                    .local_addr()
                    .map(|addr| addr.to_string())
                    .unwrap_or_else(|_| "ops".to_owned()),
                source,
            })?;
        let Ok(permit) = Arc::clone(&slots).try_acquire_owned() else {
            drop(stream);
            continue;
        };
        let shared = Arc::clone(&shared);
        let recorder = recorder.clone();
        let auth_token = Arc::clone(&auth_token);
        let tls = tls.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let _ = tokio::time::timeout(CONNECTION_TIMEOUT, async {
                match tls {
                    None => {
                        let mut stream = stream;
                        http::handle_connection(&mut stream, &shared, &recorder, &auth_token).await;
                    }
                    Some(acceptor) => {
                        if let Ok(mut stream) = acceptor.accept(stream).await {
                            http::handle_connection(&mut stream, &shared, &recorder, &auth_token)
                                .await;
                        }
                    }
                }
            })
            .await;
        });
    }
}

#[cfg(test)]
mod tests;
