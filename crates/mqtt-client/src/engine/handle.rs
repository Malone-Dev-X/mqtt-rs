//! Application-facing handle and bounded command submission.

use std::sync::Arc;

use mqtt_proto::Message;
use mqtt_proto::QoS;
use mqtt_proto::packet::SubscribeOptions;
use mqtt_proto::properties::Properties;
use mqtt_proto::topic::{TopicFilter, TopicName};
use tokio::sync::{Notify, mpsc, oneshot};

use super::command::{Command, QueuedCommand};
use super::connection::AuthRequests;
use super::reconnect::run_driver_with_persistence;
use super::subscriptions::{SUBACK_TIMEOUT, UNSUBACK_TIMEOUT};
use crate::config::ClientConfig;
use crate::error::ClientError;
use crate::event::PublishResult;

fn validate_publish_properties(
    topic: &TopicName,
    payload: &bytes::Bytes,
    qos: QoS,
    retain: bool,
    props: &Properties,
) -> Result<(), ClientError> {
    if props.is_empty() {
        return Ok(());
    }
    if props
        .get(mqtt_proto::PropertyId::SubscriptionIdentifier)
        .is_some()
    {
        return Err(ClientError::Proto(
            mqtt_proto::ProtoError::PropertyNotAllowed(
                mqtt_proto::PropertyId::SubscriptionIdentifier,
            ),
        ));
    }
    let packet = mqtt_proto::Packet::Publish(mqtt_proto::packet::Publish {
        topic: topic.clone(),
        packet_id: None,
        qos,
        dup: false,
        retain,
        payload: payload.clone(),
        props: props.clone(),
    });
    mqtt_proto::properties::validate_packet_properties(&packet).map_err(ClientError::Proto)
}

/// Client handle (Clone); communicates with the engine over a bounded channel.
#[derive(Clone)]
pub struct Client {
    pub(super) auth: Option<tokio::sync::watch::Receiver<Option<AuthRequests>>>,
    pub(super) cmd_tx: mpsc::Sender<QueuedCommand>,
    pub(super) command_bytes: Arc<tokio::sync::Semaphore>,
    pub(super) shutdown: tokio::sync::watch::Sender<bool>,
    /// Wake a reconnect backoff wait to retry immediately, for explicit reconnects or connection-state refreshes.
    pub(super) notify: Arc<Notify>,
}

impl Client {
    /// Start the driver on the current Tokio runtime and return a client handle and event receiver.
    /// Returning does not mean the network handshake is complete; the application confirms success with [`crate::ClientEvent::Connected`].
    ///
    /// # Errors
    /// Rejects enhanced authentication with a pre-v5 protocol. Network/authentication failures are retried by the background driver.
    pub async fn connect(
        config: ClientConfig,
    ) -> Result<(Client, crate::EventReceiver), ClientError> {
        super::authentication::validate_config(&config)?;
        let mut persistence =
            crate::persistence::Persistence::open(config.persistence_path.clone(), &config)?;
        if config.clean_start {
            persistence.clear_all()?;
        }
        let persistence = Arc::new(std::sync::Mutex::new(persistence));
        let (event_tx, event_rx) = crate::event_queue::channel();
        let (cmd_tx, cmd_rx) = mpsc::channel::<QueuedCommand>(256);
        let command_bytes = Arc::new(tokio::sync::Semaphore::new(
            config
                .outbound_queue_max_bytes
                .min(u32::MAX as usize)
                .min(tokio::sync::Semaphore::MAX_PERMITS),
        ));
        let notify = Arc::new(Notify::new());
        let (shutdown, shutdown_rx) = tokio::sync::watch::channel(false);
        let (auth_tx, auth_rx) = tokio::sync::watch::channel(None);
        let auth = config.enhanced_auth.as_ref().map(|_| auth_rx);
        let cfg = Arc::new(config);

        let driver_notify = notify.clone();
        tokio::spawn(async move {
            run_driver_with_persistence(
                cfg,
                cmd_rx,
                event_tx,
                driver_notify,
                shutdown_rx,
                auth_tx,
                persistence,
            )
            .await;
        });

        let client = Client {
            auth,
            cmd_tx,
            command_bytes,
            notify,
            shutdown,
        };
        Ok((client, event_rx))
    }

    /// Publish a message. Send QoS 0 only while online (drop if disconnected); QoS 1/2 behavior:
    /// - While offline, accept into a bounded queue and return `QueuedOffline`.
    /// - If sending fails as the connection drops, queue it offline and return `QueuedOffline`; replay it after reconnect.
    /// - A configured local persistence file restores queued, unacknowledged, and subscribed state on restart.
    /// - Without local persistence, reconnect does **not** restore subscriptions (clean session); the application must resubscribe.
    /// - Accepted messages incompatible with new CONNACK capabilities wait, in order, for a compatible connection.
    ///
    /// # Errors
    /// Returns [`ClientError::OutboundQueueFull`] for staged/online capacity, [`ClientError::OfflineQueueFull`] for offline capacity,
    /// [`ClientError::UnsupportedByServer`] for QoS or retain use forbidden by the current CONNACK,
    /// or [`ClientError::ShuttingDown`] if the engine has stopped.
    pub async fn publish(
        &self,
        topic: impl Into<String>,
        payload: impl Into<Vec<u8>>,
        qos: QoS,
        retain: bool,
    ) -> Result<PublishResult, ClientError> {
        self.publish_properties(topic, payload, qos, retain, Properties::new())
            .await
    }

    /// Publish a message with MQTT 5 properties.
    ///
    /// # Errors
    /// Returns [`ClientError::Proto`] for invalid MQTT 5 properties (including server-only
    /// Subscription Identifiers, disallowed property IDs, invalid values, or wildcard Response Topics)
    /// before enqueueing. See [`Self::publish`] for other failure conditions.
    pub async fn publish_properties(
        &self,
        topic: impl Into<String>,
        payload: impl Into<Vec<u8>>,
        qos: QoS,
        retain: bool,
        props: Properties,
    ) -> Result<PublishResult, ClientError> {
        let topic = TopicName::new(topic.into()).map_err(ClientError::Proto)?;
        let payload = bytes::Bytes::from(payload.into());
        validate_publish_properties(&topic, &payload, qos, retain, &props)?;
        let (tx, rx) = oneshot::channel();
        self.send_command(Command::Publish {
            message: Message::new(topic, payload, qos)
                .retain(retain)
                .properties(props),
            reply: tx,
        })
        .await?;
        rx.await.map_err(|_| ClientError::ShuttingDown)?
    }

    /// Subscribe to a filter at QoS 0/1/2, using default MQTT 5 options: `no_local=false`, `retain_as_published=false`, `retain_handling=0`, and no subscription identifier.
    /// Returns only after receiving the matching successful SUBACK; waits for at most 10 seconds.
    ///
    /// # Errors
    /// See [`Self::subscribe_with_options`].
    pub async fn subscribe(&self, filter: impl Into<String>, qos: QoS) -> Result<(), ClientError> {
        self.subscribe_with_options(filter, SubscribeOptions::new(qos))
            .await
    }

    /// Subscribe to a filter with MQTT 5 subscription options and wait for the matching successful SUBACK.
    ///
    /// # Errors
    /// Fails if the engine stops, the connection is interrupted, the broker rejects the subscription, or no SUBACK arrives within 10 seconds.
    /// Returns [`ClientError::OutboundQueueFull`] if staged-command byte capacity is exhausted.
    /// Returns [`ClientError::UnsupportedByServer`] for an unavailable subscription feature, before writing or reserving an ID.
    /// Subscription identifiers must be in `1..=268_435_455`; Maximum QoS does not limit subscription QoS.
    pub async fn subscribe_with_options(
        &self,
        filter: impl Into<String>,
        options: SubscribeOptions,
    ) -> Result<(), ClientError> {
        let filter = TopicFilter::new(filter.into()).map_err(ClientError::Proto)?;
        options.validate_for(&filter)?;
        if options
            .subscription_id
            .is_some_and(|id| !(1..=268_435_455).contains(&id))
        {
            return Err(mqtt_proto::ProtoError::MalformedProperty(
                mqtt_proto::PropertyId::SubscriptionIdentifier,
            )
            .into());
        }
        let (tx, rx) = oneshot::channel();
        self.send_command(Command::Subscribe {
            filter,
            options,
            reply: tx,
        })
        .await?;
        tokio::time::timeout(SUBACK_TIMEOUT, rx)
            .await
            .map_err(|_| ClientError::SubscriptionTimeout)?
            .map_err(|_| ClientError::NotConnected)?
    }

    /// Unsubscribe from a filter and wait at most 10 seconds for its matching successful UNSUBACK.
    ///
    /// # Errors
    /// Returns capacity, connection, transport, rejection, or timeout errors; a failed write ends the current connection.
    pub async fn unsubscribe(&self, filter: impl Into<String>) -> Result<(), ClientError> {
        let filter = TopicFilter::new(filter.into()).map_err(ClientError::Proto)?;
        let (tx, rx) = oneshot::channel();
        self.send_command(Command::Unsubscribe { filter, reply: tx })
            .await?;
        tokio::time::timeout(UNSUBACK_TIMEOUT, rx)
            .await
            .map_err(|_| ClientError::UnsubscriptionTimeout)?
            .map_err(|_| ClientError::NotConnected)?
    }

    /// Start a fresh MQTT 5 enhanced authentication exchange on the current connection.
    /// The ten-second deadline covers all rounds. Dropping the future after submission
    /// cancels only the wait. Synchronous callbacks must return promptly.
    ///
    /// # Errors
    /// Missing configuration, an offline client, or an active exchange fails locally.
    /// Rejection, timeout, protocol violations and callback failures end the connection
    /// and allow the driver to reconnect. Callback error details are discarded.
    pub async fn reauthenticate(&self) -> Result<(), ClientError> {
        let auth = self
            .auth
            .as_ref()
            .ok_or(ClientError::ReauthenticationUnavailable)?;
        let requests = auth.borrow().clone().ok_or(ClientError::NotConnected)?;
        requests.submit().await
    }

    /// Disconnect explicitly (send DISCONNECT and stop reconnecting).
    pub async fn disconnect(&self) {
        self.shutdown.send_replace(true);
        // Receiver ownership ends only after the driver has released its connection.
        self.cmd_tx.closed().await;
    }

    /// Interrupt the current reconnect backoff wait and retry the connection immediately.
    pub fn reconnect_now(&self) {
        self.notify.notify_one();
    }
}
