//! Delivery handle, independent cancellation, and completion acknowledgment.

use tokio::sync::{mpsc, watch};

use super::ConnCmd;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeliveryRefusal {
    ByteLimit,
    Full,
    Closed,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum ConnectionClose {
    Disconnect(u8),
    Shutdown,
}

/// Handle for a single connection instance; control never shares the delivery queue.
#[derive(Debug, Clone)]
pub struct ConnectionHandle {
    /// Bounded delivery/command channel for the connection actor.
    pub cmd_tx: mpsc::Sender<ConnCmd>,
    /// Authenticated principal.
    pub principal: String,
    /// Whether the connection owns a persistent session.
    pub persistent: bool,
    pub(crate) generation: u64,
    pub(crate) instance_id: u64,
    protocol_version: mqtt_proto::ProtocolVersion,
    max_packet_size: u32,
    control: watch::Sender<Option<ConnectionClose>>,
    finished: watch::Sender<bool>,
    delivery_bytes: std::sync::Arc<tokio::sync::Semaphore>,
    delivery_metrics: std::sync::Arc<crate::metrics::QueueMetrics>,
    delivery_queue: Option<std::sync::Arc<super::DeliveryQueue>>,
}

impl ConnectionHandle {
    /// Create a connection handle with default limits for the given channel, principal, and persistence.
    #[must_use]
    pub fn new(cmd_tx: mpsc::Sender<ConnCmd>, principal: String, persistent: bool) -> Self {
        Self {
            cmd_tx,
            principal,
            persistent,
            generation: 0,
            instance_id: next_instance(),
            protocol_version: mqtt_proto::ProtocolVersion::V5,
            max_packet_size: u32::MAX,
            control: watch::channel(None).0,
            finished: watch::channel(false).0,
            delivery_bytes: std::sync::Arc::new(tokio::sync::Semaphore::new(
                mqtt_proto::DEFAULT_OFFLINE_QUEUE_MAX_BYTES,
            )),
            delivery_metrics: std::sync::Arc::new(crate::metrics::QueueMetrics::new()),
            delivery_queue: None,
        }
    }

    /// Set the byte budget for queued deliveries.
    #[must_use]
    pub fn with_delivery_byte_limit(mut self, bytes: usize) -> Self {
        self.delivery_bytes = std::sync::Arc::new(tokio::sync::Semaphore::new(bytes));
        self
    }

    pub(crate) fn with_delivery_queue(
        mut self,
        queue: std::sync::Arc<super::DeliveryQueue>,
    ) -> Self {
        self.delivery_queue = Some(queue);
        self
    }

    pub(crate) fn with_generation(mut self, generation: u64) -> Self {
        self.generation = generation;
        self
    }

    pub(crate) fn with_outbound_limit(
        mut self,
        version: mqtt_proto::ProtocolVersion,
        max: u32,
    ) -> Self {
        self.protocol_version = version;
        self.max_packet_size = max;
        self
    }

    pub(crate) fn fits_outbound(&self, message: &mqtt_proto::Message) -> bool {
        mqtt_proto::Publish::new(message.topic.clone(), message.payload.clone(), message.qos)
            .packet_id(Some(mqtt_proto::PacketId(1)))
            .retain(message.retain)
            .props(message.properties.clone())
            .encoded_len(self.protocol_version)
            .is_ok_and(|size| size as u64 <= u64::from(self.max_packet_size))
    }

    /// MQTT protocol version negotiated for this connection.
    #[must_use]
    pub fn protocol_version(&self) -> mqtt_proto::ProtocolVersion {
        self.protocol_version
    }

    /// Refuse admission before a publication can consume unbounded channel bytes.
    pub(crate) fn try_deliver(
        &self,
        publish: crate::deliver::RoutedPublish,
    ) -> Result<(), DeliveryRefusal> {
        self.try_deliver_until(publish, None)
    }

    pub(crate) fn try_deliver_until(
        &self,
        publish: crate::deliver::RoutedPublish,
        expiry: Option<std::time::Instant>,
    ) -> Result<(), DeliveryRefusal> {
        if let Some(queue) = &self.delivery_queue {
            return queue
                .push(publish, expiry)
                .map(|()| crate::metrics::publish_enqueued());
        }
        let bytes = super::delivery::queued_bytes(&publish).ok_or(DeliveryRefusal::ByteLimit)?;
        let Ok(bytes) = u32::try_from(bytes) else {
            return Err(DeliveryRefusal::ByteLimit);
        };
        let Ok(permit) = self.delivery_bytes.clone().try_acquire_many_owned(bytes) else {
            return Err(DeliveryRefusal::ByteLimit);
        };
        self.cmd_tx
            .try_send(ConnCmd::Deliver(super::delivery::QueuedPublish {
                publish,
                _bytes: permit,
                _metrics: self.delivery_metrics.charge(bytes as usize),
                expiry,
            }))
            .map(|()| crate::metrics::publish_enqueued())
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => DeliveryRefusal::Full,
                mpsc::error::TrySendError::Closed(_) => DeliveryRefusal::Closed,
            })
    }

    fn queue_capacity_depth(&self) -> (usize, usize) {
        match &self.delivery_queue {
            Some(queue) => (queue.capacity(), queue.depth()),
            None => {
                let capacity = self.cmd_tx.max_capacity();
                (capacity, capacity - self.cmd_tx.capacity())
            }
        }
    }

    /// Concurrent publishers may observe the same overflow before registry removal.
    pub(crate) fn disconnect_slow_consumer(&self, client_id: &str, refusal: &'static str) {
        let reason_code = mqtt_proto::ReasonCode::QuotaExceeded as u8;
        if self.control.send_if_modified(|close| {
            if close.is_some() {
                return false;
            }
            *close = Some(ConnectionClose::Disconnect(reason_code));
            true
        }) {
            crate::metrics::incr_counter("mqtt_slow_consumer_disconnects", &[]);
            let (capacity, depth) = self.queue_capacity_depth();
            tracing::debug!(i18n_id = "cli-log-slow-consumer", client_id = %client_id,
                refusal = %refusal, reason_code, capacity, depth,
                unix_ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default().as_millis() as u64, "slow consumer disconnect requested");
        }
    }

    /// Interrupt the connection even when its delivery queue or writer is blocked.
    pub fn disconnect(&self, reason: u8) {
        self.control
            .send_replace(Some(ConnectionClose::Disconnect(reason)));
    }

    /// Request graceful shutdown even if the delivery queue or writer is blocked.
    pub fn shutdown(&self) {
        self.control.send_replace(Some(ConnectionClose::Shutdown));
    }

    pub(crate) fn control(&self) -> ConnectionControl {
        ConnectionControl(self.control.subscribe())
    }

    pub(crate) fn completion<'a>(
        &self,
        registry: &'a super::Registry,
        client_id: &str,
    ) -> Completion<'a> {
        Completion {
            finished: self.finished.clone(),
            registry,
            client_id: client_id.to_owned(),
            instance: self.cmd_tx.clone(),
        }
    }

    pub(crate) async fn wait_finished(&self) {
        let mut finished = self.finished.subscribe();
        while !*finished.borrow_and_update() {
            if finished.changed().await.is_err() {
                break;
            }
        }
    }
}

fn next_instance() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

pub(crate) struct ConnectionControl(watch::Receiver<Option<ConnectionClose>>);

impl ConnectionControl {
    pub(crate) async fn wait(&mut self) -> ConnectionClose {
        loop {
            if let Some(reason) = *self.0.borrow_and_update() {
                return reason;
            }
            if self.0.changed().await.is_err() {
                return ConnectionClose::Shutdown;
            }
        }
    }
}

pub(crate) struct Completion<'a> {
    finished: watch::Sender<bool>,
    registry: &'a super::Registry,
    client_id: String,
    instance: mpsc::Sender<ConnCmd>,
}

impl Drop for Completion<'_> {
    fn drop(&mut self) {
        // Admission must discover this instance until storage and Will finalization finish.
        self.registry.remove(&self.client_id, &self.instance);
        crate::metrics::set_gauge("mqtt_active_connections", self.registry.len() as f64);
        self.finished.send_replace(true);
    }
}
