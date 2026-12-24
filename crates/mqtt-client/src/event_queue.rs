//! Event payload ownership stays charged until receipt or receiver drop.

use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

use crate::{ClientError, ClientEvent};

struct QueuedEvent {
    event: ClientEvent,
    _bytes: OwnedSemaphorePermit,
}

pub(crate) struct EventSender {
    sender: mpsc::Sender<QueuedEvent>,
    bytes: Arc<Semaphore>,
}

/// Client events bounded to 256 entries and 64 MiB of data, including topics and properties.
/// Receiving releases the queue charge; the application then owns the returned event.
/// Closing or dropping the receiver opts out of events while leaving the client usable.
pub struct EventReceiver(mpsc::Receiver<QueuedEvent>);

pub(crate) fn channel() -> (EventSender, EventReceiver) {
    let (sender, receiver) = mpsc::channel(256);
    (
        EventSender {
            sender,
            bytes: Arc::new(Semaphore::new(mqtt_proto::DEFAULT_OFFLINE_QUEUE_MAX_BYTES)),
        },
        EventReceiver(receiver),
    )
}

fn data_bytes(event: &ClientEvent) -> usize {
    match event {
        ClientEvent::Message(message) | ClientEvent::Published { message, .. } => {
            message.buffered_size()
        }
        ClientEvent::PublishRejected { reason_string, .. } => {
            reason_string.as_ref().map_or(0, String::len)
        }
        ClientEvent::ConnectFailed(failure) => failure.detail.len(),
        ClientEvent::Connected | ClientEvent::Disconnected { .. } => 0,
    }
}

impl EventSender {
    pub(crate) fn is_closed(&self) -> bool {
        self.bytes.is_closed()
    }

    pub(crate) async fn send(&self, event: ClientEvent) -> Result<(), ClientError> {
        // Receiver closure opts out of notifications, including publication completions.
        if self.sender.is_closed() {
            return Ok(());
        }
        let size = data_bytes(&event);
        if size > mqtt_proto::DEFAULT_OFFLINE_QUEUE_MAX_BYTES {
            self.bytes.close();
            return Err(ClientError::ShuttingDown);
        }
        let permit = self
            .bytes
            .clone()
            .acquire_many_owned(size as u32)
            .await
            .map_err(|_| ClientError::ShuttingDown)?;
        let _ = self
            .sender
            .send(QueuedEvent {
                event,
                _bytes: permit,
            })
            .await;
        Ok(())
    }

    pub(crate) fn try_send(&self, event: ClientEvent) -> Result<(), ClientError> {
        let size = u32::try_from(data_bytes(&event)).map_err(|_| ClientError::ShuttingDown)?;
        let permit = self
            .bytes
            .clone()
            .try_acquire_many_owned(size)
            .map_err(|_| ClientError::ShuttingDown)?;
        self.sender
            .try_send(QueuedEvent {
                event,
                _bytes: permit,
            })
            .map_err(|_| ClientError::ShuttingDown)
    }
}

impl EventReceiver {
    /// Wait for the next event; returns `None` after closure and draining.
    pub async fn recv(&mut self) -> Option<ClientEvent> {
        self.0.recv().await.map(|entry| entry.event)
    }

    /// Receive without waiting, releasing the event's queue charge on success.
    pub fn try_recv(&mut self) -> Result<ClientEvent, mpsc::error::TryRecvError> {
        self.0.try_recv().map(|entry| entry.event)
    }

    /// Stop new events while retaining queued events for draining.
    pub fn close(&mut self) {
        self.0.close();
    }

    /// Number of events waiting to be received.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether no events are queued.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether the driver can no longer enqueue events.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.0.is_closed()
    }
}
