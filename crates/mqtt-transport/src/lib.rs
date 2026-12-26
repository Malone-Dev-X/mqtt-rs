//! Transport abstraction: unified byte streams and listeners for TCP, TLS, WS, and WSS.
//!
//! - **Unified stream**: [`Stream`] abstracts `TcpStream` / `rustls` client/server `TlsStream` / WS
//!   ([`WsByteStream`]); upper layers need only `AsyncRead + AsyncWrite`.
//! - **Client**: [`connect()`] selects TCP / TLS / WS / WSS via [`MqttUri`]'s scheme;
//!   [`TransportConfig`] holds explicit CA, client certificate, and key; without a CA the client
//!   trusts the bundled Mozilla public roots, and an explicit CA replaces them.
//! - **Server**: [`listen`] binds TCP / TLS / WS / WSS by scheme, returning [`Listener`];
//!   [`Listener::accept`] / [`Listener::accept_or_skip`] (the latter classifies **connection-level**
//!   TLS/WS handshake failures as `Ok(None)`, allowing callers to skip them and keep accepting).
//!   [`ListenerConfig`] holds server certificate/key; configuring a client CA enables mTLS and rejects anonymous clients.
//! - **WS subprotocol**: require `Sec-WebSocket-Protocol: mqtt` during handshake; MQTT frames may span
//!   WS frames ([`WsByteStream`] buffers and reassembles them).
//! - **Security**: configured `ca_pem` without parseable certificates is an error, never an empty-store fallback.
//!
//! This crate forbids local unsafe code with `#![forbid(unsafe_code)]`.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod accept;
mod connect;
pub mod error;
mod listener;
mod stream;
mod tls;
pub mod uri;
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
