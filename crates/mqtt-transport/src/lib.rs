//! mqtt-transport: unified byte streams and listeners for TCP, TLS, WebSocket, and secure WebSocket.
//!
//! [`Stream`] erases TCP streams, `rustls` TLS streams, and [`WsByteStream`] behind
//! `AsyncRead + AsyncWrite`, so upper layers do not branch on transport. [`MqttUri`] parses
//! `mqtt://`, `mqtts://`, `ws://`, and `wss://` targets and [`Scheme`] classifies them.
//!
//! # Entry points
//!
//! - Client: [`connect()`] opens a stream for an [`MqttUri`] using [`TransportConfig`]. Without an
//!   explicit CA, the bundled Mozilla roots are trusted; an explicit `ca_pem` replaces them.
//! - Server: [`listen`] binds an [`MqttUri`] with [`ListenerConfig`] and returns a [`Listener`].
//!   [`Listener::accept`] and [`Listener::accept_or_skip`] yield streams and peer addresses,
//!   where `accept_or_skip` returns `Ok(None)` for connection-level TLS or WebSocket handshake
//!   failures and keeps the listener healthy. [`PreparedTlsAcceptor`] and [`TlsAcceptorSlot`]
//!   support atomically replacing TLS material, [`PendingConnection`] separates TCP acceptance
//!   from handshake, and [`WsStreamSocket`] exposes WebSocket message framing.
//! - WebSocket connections require the `mqtt` subprotocol; MQTT frames may span WebSocket frames,
//!   and [`WsByteStream`] buffers and reassembles them.
//!
//! All supported items are available from the crate root; no submodules are public.
//!
//! # Security, errors, and compatibility
//!
//! Configured `ca_pem` without parseable certificates is an error rather than an empty trust-store
//! fallback. Failures return [`TransportError`] or [`TlsConfigError`]; public enums are
//! `#[non_exhaustive]` and require wildcard arms in downstream matches.
//!
//! # Examples
//!
//! Parse a URI without network I/O:
//!
//! ```
//! use mqtt_transport::{MqttUri, Scheme};
//!
//! let uri = MqttUri::parse("mqtts://broker.example:8883/mqtt").unwrap();
//! assert_eq!(uri.scheme, Scheme::Tls);
//! assert_eq!(uri.socket_addr(), "broker.example:8883");
//! ```
//!
//! Connect with the same URI:
//!
//! ```no_run
//! use mqtt_transport::{MqttUri, TransportConfig, connect};
//!
//! # async fn demo() -> Result<(), mqtt_transport::TransportError> {
//! let uri = MqttUri::parse("mqtt://127.0.0.1:1883").unwrap();
//! let stream = connect(&uri, &TransportConfig::default()).await?;
//! let _ = stream;
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod accept;
mod connect;
mod error;
mod listener;
mod stream;
mod tls;
mod uri;
mod websocket;

pub use accept::PendingConnection;
pub use connect::connect;
pub use error::{TlsConfigError, TransportError};
pub use listener::{Listener, PreparedTlsAcceptor, TlsAcceptorSlot, listen};
pub use stream::{Stream, WsByteStream};
pub use uri::{MqttUri, Scheme};
pub use websocket::WsStreamSocket;

#[cfg(test)]
mod tests;

/// Client connection configuration.
#[derive(Debug, Clone, Default)]
pub struct TransportConfig {
    /// Client certificate chain PEM (mTLS).
    pub client_cert_pem: Option<Vec<u8>>,
    /// Client private key PEM (mTLS).
    pub client_key_pem: Option<Vec<u8>>,
    /// Trusted CA PEM for TLS server certificates; an explicit CA replaces the bundled Mozilla
    /// public roots, which are used when this is None.
    pub ca_pem: Option<Vec<u8>>,
}

/// Listener configuration.
#[derive(Debug, Clone, Default)]
pub struct ListenerConfig {
    /// Server certificate chain PEM.
    pub cert_pem: Option<Vec<u8>>,
    /// Server private key PEM.
    pub key_pem: Option<Vec<u8>>,
    /// mTLS client CA PEM (mqtt-broker uses it as the **root** trust store: the broker requires
    /// a client certificate during TLS handshake, which supplies authentication evidence).
    pub client_ca_pem: Option<Vec<u8>>,
}
