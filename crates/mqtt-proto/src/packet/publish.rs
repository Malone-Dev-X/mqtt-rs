//! PUBLISH and QoS acknowledgement packet definitions.

use bytes::Bytes;

use crate::packet::PacketId;
use crate::properties::Properties;
use crate::qos::QoS;
use crate::reason::ReasonCode;
use crate::topic::TopicName;

/// PUBLISH with a zero-copy payload (`Bytes`).
#[derive(Debug, Clone)]
pub struct Publish {
    /// Target topic name.
    pub topic: TopicName,
    /// Packet identifier; required for QoS 1/2 and absent for QoS 0.
    pub packet_id: Option<PacketId>,
    /// Delivery QoS level.
    pub qos: QoS,
    /// DUP flag indicating a retransmission.
    pub dup: bool,
    /// RETAIN flag requesting retained storage or delivery.
    pub retain: bool,
    /// Application payload bytes.
    pub payload: Bytes,
    /// MQTT 5 properties; empty on MQTT 3.
    pub props: Properties,
}

impl Publish {
    /// Construct with dup=false, retain=false, packet_id=None, and no properties.
    #[must_use]
    pub fn new(topic: TopicName, payload: Bytes, qos: QoS) -> Self {
        Self {
            topic,
            packet_id: None,
            qos,
            dup: false,
            retain: false,
            payload,
            props: Properties::new(),
        }
    }

    /// Set packet_id (required for QoS>0).
    #[must_use]
    pub fn packet_id(mut self, pid: Option<PacketId>) -> Self {
        self.packet_id = pid;
        self
    }

    /// Set the dup flag (retransmission).
    #[must_use]
    pub fn dup(mut self, dup: bool) -> Self {
        self.dup = dup;
        self
    }

    /// Set the retain flag.
    #[must_use]
    pub fn retain(mut self, retain: bool) -> Self {
        self.retain = retain;
        self
    }

    /// Set properties.
    #[must_use]
    pub fn props(mut self, props: Properties) -> Self {
        self.props = props;
        self
    }

    /// Payload slice (zero-copy borrow).
    #[must_use]
    pub fn payload_bytes(&self) -> &[u8] {
        &self.payload
    }
}

/// PUBACK (QoS1 acknowledgment).
#[derive(Debug, Clone)]
pub struct Puback {
    /// Acknowledged packet identifier.
    pub packet_id: PacketId,
    /// Result reason code (MQTT 5); success on MQTT 3.
    pub reason: ReasonCode,
    /// MQTT 5 properties; empty on MQTT 3.
    pub props: Properties,
}

/// PUBREC (first QoS2 acknowledgment).
#[derive(Debug, Clone)]
pub struct Pubrec {
    /// Acknowledged packet identifier.
    pub packet_id: PacketId,
    /// Result reason code (MQTT 5); success on MQTT 3.
    pub reason: ReasonCode,
    /// MQTT 5 properties; empty on MQTT 3.
    pub props: Properties,
}

/// PUBREL (QoS2 release; fixed-header flags must be 0010).
#[derive(Debug, Clone)]
pub struct Pubrel {
    /// Packet identifier being released.
    pub packet_id: PacketId,
    /// Result reason code (MQTT 5); success on MQTT 3.
    pub reason: ReasonCode,
    /// MQTT 5 properties; empty on MQTT 3.
    pub props: Properties,
}

/// PUBCOMP (QoS2 completion).
#[derive(Debug, Clone)]
pub struct Pubcomp {
    /// Completed packet identifier.
    pub packet_id: PacketId,
    /// Result reason code (MQTT 5); success on MQTT 3.
    pub reason: ReasonCode,
    /// MQTT 5 properties; empty on MQTT 3.
    pub props: Properties,
}
