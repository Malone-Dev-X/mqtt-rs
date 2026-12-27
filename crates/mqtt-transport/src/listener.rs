//! Server binding and listener address/accept operations.

use std::sync::{Arc, RwLock};

use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

use crate::tls::build_server_acceptor;
use crate::{ListenerConfig, MqttUri, Scheme, Stream, TransportError};

/// Shared, atomically replaceable TLS acceptor owned by a TLS listener.
///
/// Accepted connections snapshot the current acceptor; replacing it affects later handshakes
/// without rebinding or disturbing established connections.
#[derive(Clone)]
pub struct TlsAcceptorSlot {
    inner: Arc<RwLock<Arc<TlsAcceptor>>>,
}

/// Validated TLS material ready to activate on a [`TlsAcceptorSlot`].
pub struct PreparedTlsAcceptor(Arc<TlsAcceptor>);

impl TlsAcceptorSlot {
    /// Parse and validate server TLS material for a new listener.
    ///
    /// # Errors
    /// Return [`TransportError`] when certificate, key, or client CA material is invalid.
    pub fn new(config: &ListenerConfig) -> Result<Self, TransportError> {
        Ok(Self {
            inner: Arc::new(RwLock::new(Arc::new(build_server_acceptor(config)?))),
        })
    }

    /// Parse and validate replacement material without changing the active acceptor.
    ///
    /// # Errors
    /// Return [`TransportError`] when certificate, key, or client CA material is invalid.
    pub fn prepare(config: &ListenerConfig) -> Result<PreparedTlsAcceptor, TransportError> {
        Ok(PreparedTlsAcceptor(Arc::new(build_server_acceptor(
            config,
        )?)))
    }

    /// Activate previously validated material for subsequent handshakes.
    pub fn install(&self, prepared: PreparedTlsAcceptor) {
        *self.inner.write().unwrap_or_else(|lock| lock.into_inner()) = prepared.0;
    }

    pub(crate) fn current(&self) -> Arc<TlsAcceptor> {
        self.inner
            .read()
            .unwrap_or_else(|lock| lock.into_inner())
            .clone()
    }
}

/// Listener handle.
pub struct Listener {
    pub(crate) inner: ListenerInner,
}

pub(crate) enum ListenerInner {
    Tcp(TcpListener),
    Tls(TcpListener, TlsAcceptorSlot),
    Ws(TcpListener),
    Wss(TcpListener, TlsAcceptorSlot),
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

    /// Shared TLS acceptor slot for `mqtts://` and `wss://` listeners; `None` for plaintext.
    #[must_use]
    pub fn tls_acceptor_slot(&self) -> Option<TlsAcceptorSlot> {
        match &self.inner {
            ListenerInner::Tcp(_) | ListenerInner::Ws(_) => None,
            ListenerInner::Tls(_, slot) | ListenerInner::Wss(_, slot) => Some(slot.clone()),
        }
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
            let slot = TlsAcceptorSlot::new(cfg)?;
            let l = TcpListener::bind(&addr).await?;
            Ok(Listener {
                inner: ListenerInner::Tls(l, slot),
            })
        }
        Scheme::Ws => {
            let l = TcpListener::bind(&addr).await?;
            Ok(Listener {
                inner: ListenerInner::Ws(l),
            })
        }
        Scheme::Wss => {
            let slot = TlsAcceptorSlot::new(cfg)?;
            let l = TcpListener::bind(&addr).await?;
            Ok(Listener {
                inner: ListenerInner::Wss(l, slot),
            })
        }
    }
}
