use super::WsByteStream;
use std::{
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};
use tokio_tungstenite::tungstenite::{Error as WsErr, Message as WsMsg};

#[derive(Default)]
struct Gate {
    ready: bool,
    sent: Vec<WsMsg>,
}

impl futures::Stream for Gate {
    type Item = Result<WsMsg, WsErr>;
    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Pending
    }
}

impl futures::Sink<WsMsg> for Gate {
    type Error = WsErr;
    fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), WsErr>> {
        if self.ready {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    }
    fn start_send(mut self: Pin<&mut Self>, message: WsMsg) -> Result<(), WsErr> {
        self.sent.push(message);
        Ok(())
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), WsErr>> {
        Poll::Ready(Ok(()))
    }
    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), WsErr>> {
        Poll::Ready(Ok(()))
    }
}

/// Configurable fake WS stream: each hook yields its queued poll result.
#[derive(Default)]
struct Scripted {
    next: std::collections::VecDeque<Poll<Option<Result<WsMsg, WsErr>>>>,
    ready_fails: bool,
    send_fails: bool,
    flush_pending: bool,
    close_fails: bool,
}

impl futures::Stream for Scripted {
    type Item = Result<WsMsg, WsErr>;
    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.next.pop_front().unwrap_or(Poll::Pending)
    }
}

impl futures::Sink<WsMsg> for Scripted {
    type Error = WsErr;
    fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), WsErr>> {
        if self.ready_fails {
            Poll::Ready(Err(WsErr::ConnectionClosed))
        } else {
            Poll::Ready(Ok(()))
        }
    }
    fn start_send(self: Pin<&mut Self>, _: WsMsg) -> Result<(), WsErr> {
        if self.send_fails {
            Err(WsErr::ConnectionClosed)
        } else {
            Ok(())
        }
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), WsErr>> {
        if self.flush_pending {
            Poll::Pending
        } else {
            Poll::Ready(Ok(()))
        }
    }
    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), WsErr>> {
        if self.close_fails {
            Poll::Ready(Err(WsErr::ConnectionClosed))
        } else {
            Poll::Ready(Ok(()))
        }
    }
}

fn scripted() -> Scripted {
    Scripted::default()
}

mod read;
mod write;
