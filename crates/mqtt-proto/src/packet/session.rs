//! Application messages and session-control packet definitions.

use bytes::Bytes;

use crate::properties::Properties;
use crate::qos::QoS;
use crate::reason::ReasonCode;
use crate::topic::TopicName;

/// Application message (PUBLISH delivery semantics; SSOT shared by session/client/broker).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    /// Source topic name.
    pub topic: TopicName,
    /// Application payload bytes.
    pub payload: Bytes,
    /// Delivery QoS level.
    pub qos: QoS,
    /// Retain flag.
    pub retain: bool,
    /// MQTT 5 properties; empty on MQTT 3.
    pub properties: Properties,
}

impl Message {
    /// Construct with retain=false and no properties.
    #[must_use]
    pub fn new(topic: TopicName, payload: Bytes, qos: QoS) -> Self {
        Self {
            topic,
            payload,
            qos,
            retain: false,
            properties: Properties::new(),
        }
    }

    /// Set the retain flag.
    #[must_use]
    pub fn retain(mut self, retain: bool) -> Self {
        self.retain = retain;
        self
    }

    /// Set properties.
    #[must_use]
    pub fn properties(mut self, properties: Properties) -> Self {
        self.properties = properties;
        self
    }
}

/// DISCONNECT (bidirectional in v5).
#[derive(Debug, Clone)]
pub struct Disconnect {
    /// Disconnect reason code.
    pub reason: ReasonCode,
    /// DISCONNECT properties (MQTT 5); empty on MQTT 3.
    pub props: Properties,
}

/// AUTH (v5 enhanced authentication).
#[derive(Debug, Clone)]
pub struct Auth {
    /// Authentication reason code.
    pub reason: ReasonCode,
    /// AUTH properties (MQTT 5); empty on MQTT 3.
    pub props: Properties,
    /// Convenience field for the Authentication Data property; AUTH has no payload.
    pub data: Bytes,
}
