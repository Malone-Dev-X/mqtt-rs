//! One exchange belongs to one transport, independently of the resumable session.

use mqtt_proto::{Packet, ReasonCode, packet::Auth};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::time::{Duration, Instant, timeout_at};

use super::super::authentication::Authentication;
use super::{ClientConfig, ClientError, Connection};

pub(in crate::engine) struct Reply {
    result: oneshot::Sender<Result<(), ClientError>>,
    permit: OwnedSemaphorePermit,
}

impl Reply {
    fn send(self, result: Result<(), ClientError>) {
        drop(self.permit);
        let _ = self.result.send(result);
    }
}

#[derive(Clone)]
pub(in crate::engine) struct AuthRequests {
    sender: mpsc::Sender<Reply>,
    available: std::sync::Arc<Semaphore>,
}

impl AuthRequests {
    pub(in crate::engine) fn channel() -> (Self, mpsc::Receiver<Reply>) {
        let (sender, receiver) = mpsc::channel(1);
        (
            Self {
                sender,
                available: std::sync::Arc::new(Semaphore::new(1)),
            },
            receiver,
        )
    }

    pub(in crate::engine) async fn submit(self) -> Result<(), ClientError> {
        // The driver owns the permit even when the caller drops its future.
        let permit = self
            .available
            .try_acquire_owned()
            .map_err(|_| ClientError::ReauthenticationInProgress)?;
        let (result, wait) = oneshot::channel();
        self.sender
            .try_send(Reply { result, permit })
            .map_err(|_| ClientError::NotConnected)?;
        wait.await.map_err(|_| ClientError::NotConnected)?
    }
}

pub(super) struct Exchange<'a> {
    auth: Authentication<'a>,
    deadline: Instant,
    reply: Reply,
}

impl Exchange<'_> {
    pub(super) fn deadline(&self) -> Instant {
        self.deadline
    }
}

pub(super) fn complete(exchange: &mut Option<Exchange<'_>>, result: Result<(), ClientError>) {
    if let Some(Exchange { reply, .. }) = exchange.take() {
        reply.send(result);
    }
}

pub(super) async fn start<'a>(
    conn: &mut Connection,
    cfg: &'a ClientConfig,
    exchange: &mut Option<Exchange<'a>>,
    reply: Reply,
) -> bool {
    let Some(config) = &cfg.enhanced_auth else {
        reply.send(Err(ClientError::ReauthenticationUnavailable));
        return true;
    };
    let Ok((auth, packet)) = Authentication::restart(config) else {
        reply.send(Err(ClientError::ReauthenticationFailed));
        return false;
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    *exchange = Some(Exchange {
        auth,
        deadline,
        reply,
    });
    match timeout_at(deadline, conn.send_packet(Packet::Auth(packet))).await {
        Ok(Ok(())) => true,
        Ok(Err(_)) => {
            complete(exchange, Err(ClientError::NotConnected));
            false
        }
        Err(_) => {
            complete(exchange, Err(ClientError::ReauthenticationTimeout));
            false
        }
    }
}

pub(super) async fn receive(
    conn: &mut Connection,
    exchange: &mut Option<Exchange<'_>>,
    packet: Auth,
) -> bool {
    let Some(active) = exchange.as_mut() else {
        return false;
    };
    let result = if packet.reason == ReasonCode::Success {
        active.auth.verify(packet).map(|()| None)
    } else {
        active
            .auth
            .respond(packet)
            .map(Some)
            .map_err(|err| match err {
                ClientError::ProtocolViolation => err,
                _ => ClientError::ReauthenticationFailed,
            })
    };
    // Synchronous callbacks can run past the timer without yielding to the runtime.
    if Instant::now() >= active.deadline {
        complete(exchange, Err(ClientError::ReauthenticationTimeout));
        return false;
    }
    match result {
        Ok(Some(response)) => conn.send_packet(Packet::Auth(response)).await.is_ok(),
        Ok(None) => {
            complete(exchange, Ok(()));
            true
        }
        Err(error) => {
            complete(exchange, Err(error));
            false
        }
    }
}
