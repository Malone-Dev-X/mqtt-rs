//! Server binding and listener address/accept operations.

use std::sync::Arc;

use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

use crate::tls::build_server_acceptor;
use crate::{ListenerConfig, MqttUri, Scheme, Stream, TransportError};

/// Listener handle.
pub struct Listener {
    pub(crate) inner: ListenerInner,
}

pub(crate) enum ListenerInner {
    Tcp(TcpListener),
    Tls(TcpListener, Arc<TlsAcceptor>),
    Ws(TcpListener),
    Wss(TcpListener, Arc<TlsAcceptor>),
}

impl Listener {
    /// Accept a connection, returning its stream and remote address.
    ///
    /// # Errors
    /// Return [`TransportError`] on accept or TLS handshake failure.
    pub async fn accept(&self) -> Result<(Box<dyn Stream>, std::net::SocketAddr), TransportError> {
        self.accept_pending().await?.handshake().await
    }

    /// Accept with classified errors (callers assess listener health by failure level):
    /// - `Ok(None)`: **connection-level** failure (TLS handshake / WS upgrade failure: plain TCP probes,
    ///   certificate rejection, or a missing `mqtt` subprotocol); the listener remains healthy.
    /// - `Err(_)`: **listener-level** accept failure; callers may back off or terminate the listener.
    ///
    /// # Errors
    /// Return [`TransportError`] on listener-level accept failure.
    pub async fn accept_or_skip(
        &self,
    ) -> Result<Option<(Box<dyn Stream>, std::net::SocketAddr)>, TransportError> {
        Ok(self.accept_pending().await?.handshake().await.ok())
    }

    /// Local listener address.
    ///
    /// # Errors
    /// Return [`TransportError`] if the local address cannot be obtained.
    pub fn local_addr(&self) -> Result<std::net::SocketAddr, TransportError> {
        Ok(match &self.inner {
            ListenerInner::Tcp(l)
            | ListenerInner::Tls(l, _)
            | ListenerInner::Ws(l)
            | ListenerInner::Wss(l, _) => l.local_addr()?,
        })
    }
}

/// Create a server listener by URI scheme.
///
/// # Errors
/// Return [`TransportError`] on invalid URI, missing TLS material (mqtts/wss), or bind failure.
pub async fn listen(uri: &MqttUri, cfg: &ListenerConfig) -> Result<Listener, TransportError> {
    let addr = uri.socket_addr();
    match uri.scheme {
        Scheme::Tcp => {
            let l = TcpListener::bind(&addr).await?;
            Ok(Listener {
                inner: ListenerInner::Tcp(l),
            })
        }
        Scheme::Tls => {
            let acceptor = build_server_acceptor(cfg)?;
            let l = TcpListener::bind(&addr).await?;
            Ok(Listener {
                inner: ListenerInner::Tls(l, Arc::new(acceptor)),
            })
        }
        Scheme::Ws => {
            let l = TcpListener::bind(&addr).await?;
            Ok(Listener {
                inner: ListenerInner::Ws(l),
            })
        }
        Scheme::Wss => {
            let acceptor = build_server_acceptor(cfg)?;
            let l = TcpListener::bind(&addr).await?;
            Ok(Listener {
                inner: ListenerInner::Wss(l, Arc::new(acceptor)),
            })
        }
    }
}
