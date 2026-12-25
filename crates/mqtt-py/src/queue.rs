//! Shared entry and data-byte budgets for Python event and callback ownership.

use std::sync::{Arc, mpsc};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc as tokio_mpsc};

pub(crate) struct Sender<T> {
    sender: mpsc::SyncSender<(T, OwnedSemaphorePermit)>,
    bytes: Arc<Semaphore>,
}

pub(crate) struct Receiver<T>(mpsc::Receiver<(T, OwnedSemaphorePermit)>);

pub(crate) struct AsyncSender<T> {
    sender: tokio_mpsc::Sender<(T, OwnedSemaphorePermit)>,
    bytes: Arc<Semaphore>,
}

pub(crate) struct AsyncReceiver<T>(tokio_mpsc::Receiver<(T, OwnedSemaphorePermit)>);

pub(crate) fn channel<T>() -> (Sender<T>, Receiver<T>) {
    let (sender, receiver) = mpsc::sync_channel(256);
    (
        Sender {
            sender,
            bytes: Arc::new(Semaphore::new(mqtt_proto::DEFAULT_OFFLINE_QUEUE_MAX_BYTES)),
        },
        Receiver(receiver),
    )
}

pub(crate) fn async_channel<T>() -> (AsyncSender<T>, AsyncReceiver<T>) {
    let (sender, receiver) = tokio_mpsc::channel(256);
    (
        AsyncSender {
            sender,
            bytes: Arc::new(Semaphore::new(mqtt_proto::DEFAULT_OFFLINE_QUEUE_MAX_BYTES)),
        },
        AsyncReceiver(receiver),
    )
}

impl<T> Sender<T> {
    /// Failure terminates the driver; waiting here would block command reentry and shutdown.
    pub(crate) fn send(&self, value: T, bytes: usize) -> bool {
        let Ok(bytes) = u32::try_from(bytes) else {
            return false;
        };
        let Ok(permit) = self.bytes.clone().try_acquire_many_owned(bytes) else {
            return false;
        };
        self.sender.try_send((value, permit)).is_ok()
    }
}

impl<T> Receiver<T> {
    pub(crate) fn recv(&self) -> Option<T> {
        self.0.recv().ok().map(|(value, _permit)| value)
    }
}

impl<T> AsyncSender<T> {
    /// Failure terminates the driver; waiting here would block command reentry and shutdown.
    pub(crate) fn send(&self, value: T, bytes: usize) -> bool {
        let Ok(bytes) = u32::try_from(bytes) else {
            return false;
        };
        let Ok(permit) = self.bytes.clone().try_acquire_many_owned(bytes) else {
            return false;
        };
        self.sender.try_send((value, permit)).is_ok()
    }
}

impl<T> AsyncReceiver<T> {
    pub(crate) async fn recv(&mut self) -> Option<T> {
        self.0.recv().await.map(|(value, _permit)| value)
    }
}
