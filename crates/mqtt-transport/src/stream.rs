//! Byte-stream contract and WebSocket message adaptation.

use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream as ClientTlsStream;
use tokio_rustls::server::TlsStream as ServerTlsStream;

use crate::websocket::{WsMsg, WsStreamSocket};

#[cfg(test)]
mod tests;

/// Asynchronously readable/writable transport byte stream.
pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send + 'static {}

impl Stream for TcpStream {}
impl Stream for ClientTlsStream<TcpStream> {}
impl Stream for ServerTlsStream<TcpStream> {}
impl<T> Stream for WsByteStream<T> where T: WsStreamSocket {}

/// Adapt WS messages into a byte stream, allowing MQTT packets to span WS frames.
pub struct WsByteStream<T> {
    inner: T,
    read_buf: bytes::BytesMut,
}

impl<T: WsStreamSocket> WsByteStream<T> {
    /// Wrap a WebSocket message stream as an MQTT byte stream.
    #[must_use]
    pub fn new(inner: T) -> Self {
        Self {
            inner,
            read_buf: bytes::BytesMut::new(),
        }
    }
}

impl<T: WsStreamSocket> AsyncRead for WsByteStream<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let this = self.get_mut();
        loop {
            if !this.read_buf.is_empty() {
                let n = std::cmp::min(buf.remaining(), this.read_buf.len());
                let chunk = this.read_buf.split_to(n);
                buf.put_slice(&chunk);
                return Poll::Ready(Ok(()));
            }
            match futures::Stream::poll_next(Pin::new(&mut this.inner), cx) {
                Poll::Ready(Some(Ok(msg))) => match msg {
                    WsMsg::Binary(data) => this.read_buf.extend_from_slice(&data),
                    WsMsg::Text(_) => {
                        return Poll::Ready(Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "MQTT requires binary WebSocket messages",
                        )));
                    }
                    _ => {}
                },
                Poll::Ready(Some(Err(e))) => {
                    return Poll::Ready(Err(std::io::Error::other(e.to_string())));
                }
                Poll::Ready(None) => return Poll::Ready(Ok(())),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl<T: WsStreamSocket> AsyncWrite for WsByteStream<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        // Ensure readiness before start_send (fully qualified futures::Sink to avoid ambiguity).
        match futures::Sink::poll_ready(Pin::new(&mut this.inner), cx) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(e)) => return Poll::Ready(Err(io_err(e))),
            Poll::Pending => return Poll::Pending,
        }
        let msg = WsMsg::Binary(bytes::Bytes::copy_from_slice(buf));
        if let Err(e) = futures::Sink::start_send(Pin::new(&mut this.inner), msg) {
            return Poll::Ready(Err(io_err(e)));
        }
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        // Both futures::Sink and tokio::io::AsyncWrite exist; qualify the Sink version.
        match futures::Sink::poll_flush(Pin::new(&mut self.get_mut().inner), cx) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(e)) => Poll::Ready(Err(io_err(e))),
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match futures::Sink::poll_close(Pin::new(&mut self.get_mut().inner), cx) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(e)) => Poll::Ready(Err(io_err(e))),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Map tungstenite errors to io::Error.
fn io_err(e: tokio_tungstenite::tungstenite::Error) -> std::io::Error {
    std::io::Error::other(e.to_string())
}
