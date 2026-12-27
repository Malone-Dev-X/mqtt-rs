//! Accept TCP separately so the listener owner can bound and cancel transport handshakes.

use std::net::SocketAddr;
use std::sync::Arc;

use tokio::net::TcpStream;
use tokio_rustls::TlsAcceptor;

use crate::listener::ListenerInner;
use crate::websocket::accept_ws_mqtt;
use crate::{Listener, Stream, TransportError, WsByteStream};

enum Mode {
    Tcp,
    Tls(Arc<TlsAcceptor>),
    Ws,
    Wss(Arc<TlsAcceptor>),
}

/// One accepted socket, before TLS and/or WebSocket negotiation.
pub struct PendingConnection {
    tcp: TcpStream,
    peer: SocketAddr,
    mode: Mode,
}

impl Listener {
    /// Accept only TCP; the caller owns the handshake deadline and concurrency slot.
    pub async fn accept_pending(&self) -> Result<PendingConnection, TransportError> {
        let listener = match &self.inner {
            ListenerInner::Tcp(listener)
            | ListenerInner::Tls(listener, _)
            | ListenerInner::Ws(listener)
            | ListenerInner::Wss(listener, _) => listener,
        };
        let (tcp, peer) = listener.accept().await?;
        // Snapshot after accept so a reload while waiting cannot pin stale TLS material.
        let mode = match &self.inner {
            ListenerInner::Tcp(_) => Mode::Tcp,
            ListenerInner::Tls(_, slot) => Mode::Tls(slot.current()),
            ListenerInner::Ws(_) => Mode::Ws,
            ListenerInner::Wss(_, slot) => Mode::Wss(slot.current()),
        };
        Ok(PendingConnection { tcp, peer, mode })
    }
}

impl PendingConnection {
    /// Complete transport negotiation; malformed handshakes affect only this connection.
    pub async fn handshake(self) -> Result<(Box<dyn Stream>, SocketAddr), TransportError> {
        let stream: Box<dyn Stream> = match self.mode {
            Mode::Tcp => Box::new(self.tcp),
            Mode::Tls(acceptor) => Box::new(acceptor.accept(self.tcp).await?),
            Mode::Ws => Box::new(WsByteStream::new(accept_ws_mqtt(self.tcp).await?)),
            Mode::Wss(acceptor) => {
                let tls = acceptor.accept(self.tcp).await?;
                Box::new(WsByteStream::new(accept_ws_mqtt(tls).await?))
            }
        };
        Ok((stream, self.peer))
    }
}
