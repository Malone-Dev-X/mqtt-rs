//! Transport-layer errors.

use thiserror::Error;

/// Invalid or missing TLS certificate, key, or CA material.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum TlsConfigError {
    /// Server certificate path is not configured.
    #[error("missing server certificate")]
    MissingCertificate,
    /// Server certificate file is empty.
    #[error("empty server certificate")]
    EmptyCertificate,
    /// Server certificate file contains no certificate.
    #[error("no certificate found")]
    NoCertificates,
    /// Private key path is not configured.
    #[error("missing private key")]
    MissingPrivateKey,
    /// Private key file is empty.
    #[error("empty private key")]
    EmptyPrivateKey,
    /// Private key file contains no key.
    #[error("no private key found")]
    NoPrivateKey,
    /// CA certificate material is empty.
    #[error("empty CA certificate material")]
    EmptyCa,
    /// CA material contains no certificate.
    #[error("no CA certificate found")]
    NoCaCertificates,
    /// Client CA certificate material is empty.
    #[error("empty client CA certificate material")]
    EmptyClientCa,
    /// Client CA material contains no certificate.
    #[error("no client CA certificate found")]
    NoClientCaCertificates,
}

/// Transport URI, TLS, WebSocket, connection, or I/O failures.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum TransportError {
    /// URI missing a host.
    #[error("missing host in URI")]
    MissingHost,
    /// URI missing a port.
    #[error("missing port in URI")]
    MissingPort,
    /// Unsupported scheme.
    #[error("unsupported scheme: {0}")]
    UnsupportedScheme(String),
    /// URI parsing failed.
    #[error("invalid URI: {0}")]
    InvalidUri(String),
    /// Missing TLS certificate/key.
    #[error("TLS configuration error: {0}")]
    TlsConfig(#[source] TlsConfigError),
    /// TLS certificate/key loading failed.
    #[error("TLS material error: {0}")]
    TlsMaterial(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// Invalid WS subprotocol (must be mqtt).
    #[error("invalid WebSocket subprotocol: {0}")]
    WsSubprotocol(String),
    /// Connection failed.
    #[error("connect failed: {0}")]
    Connect(String),
    /// Listen failed.
    #[error("listen failed: {0}")]
    Listen(String),
    /// I/O error.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}
