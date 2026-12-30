//! Per-connection delivery queue with policy-aware admission.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use tokio::sync::{Notify, Semaphore};

use super::connection::DeliveryRefusal;
use super::delivery::QueuedPublish;
use crate::config::OverflowPolicy;
use crate::deliver::RoutedPublish;
use crate::metrics::QueueMetrics;

#[derive(Debug)]
struct QueueState {
    entries: VecDeque<QueuedPublish>,
    closed: bool,
}

#[derive(Debug)]
pub(crate) struct DeliveryQueue {
    state: Mutex<QueueState>,
    notify: Notify,
    capacity: usize,
    bytes: Arc<Semaphore>,
    byte_limit: usize,
    policy: OverflowPolicy,
    metrics: Arc<QueueMetrics>,
}

#[derive(Debug)]
pub(crate) struct DeliveryConsumer {
    queue: Arc<DeliveryQueue>,
}

impl DeliveryQueue {
    pub(crate) fn new(
        capacity: usize,
        byte_limit: usize,
        policy: OverflowPolicy,
    ) -> (Arc<Self>, DeliveryConsumer) {
        let queue = Arc::new(Self {
            state: Mutex::new(QueueState {
                entries: VecDeque::with_capacity(capacity),
                closed: false,
            }),
            notify: Notify::new(),
            capacity,
            bytes: Arc::new(Semaphore::new(byte_limit)),
            byte_limit,
            policy,
            metrics: Arc::new(QueueMetrics::new()),
        });
        let consumer = DeliveryConsumer {
            queue: Arc::clone(&queue),
        };
        (queue, consumer)
    }

    pub(crate) fn push(
        &self,
        publish: RoutedPublish,
        expiry: Option<Instant>,
    ) -> Result<(), DeliveryRefusal> {
        let bytes = super::delivery::queued_bytes(&publish).ok_or(DeliveryRefusal::ByteLimit)?;
        if bytes > self.byte_limit {
            return Err(DeliveryRefusal::ByteLimit);
        }
        let Ok(bytes) = u32::try_from(bytes) else {
            return Err(DeliveryRefusal::ByteLimit);
        };
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.closed {
            return Err(DeliveryRefusal::Closed);
        }
        loop {
            if state.entries.len() >= self.capacity {
                if self.policy != OverflowPolicy::DropOld {
                    return Err(DeliveryRefusal::Full);
                }
                let Some(old) = state.entries.pop_front() else {
                    return Err(DeliveryRefusal::Full);
                };
                drop(old);
                crate::metrics::outbound_evicted();
                continue;
            }
            let Ok(permit) = self.bytes.clone().try_acquire_many_owned(bytes) else {
                if self.policy == OverflowPolicy::DropOld
                    && let Some(old) = state.entries.pop_front()
                {
                    drop(old);
                    crate::metrics::outbound_evicted();
                    continue;
                }
                return Err(DeliveryRefusal::ByteLimit);
            };
            state.entries.push_back(QueuedPublish {
                publish,
                _bytes: permit,
                _metrics: self.metrics.charge(bytes as usize),
                expiry,
            });
            drop(state);
            self.notify.notify_one();
            return Ok(());
        }
    }

    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    pub(crate) fn depth(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entries
            .len()
    }
}

impl DeliveryConsumer {
    /// Wait for the next queued delivery; dropping the future never loses a delivery.
    pub(crate) async fn recv(&self) -> Option<QueuedPublish> {
        loop {
            let notified = self.queue.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self
                    .queue
                    .state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if let Some(entry) = state.entries.pop_front() {
                    return Some(entry);
                }
                if state.closed {
                    return None;
                }
            }
            notified.await;
        }
    }
}

impl Drop for DeliveryConsumer {
    fn drop(&mut self) {
        let mut state = self
            .queue
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.closed = true;
        state.entries.clear();
        self.queue.notify.notify_waiters();
    }
}

#[cfg(test)]
mod tests;
