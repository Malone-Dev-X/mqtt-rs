//! CONNECT-family packet definitions.

use alloc::string::String;
use bytes::Bytes;

use crate::error::ProtoError;
use crate::properties::Properties;
use crate::qos::QoS;
use crate::reason::ReasonCode;
use crate::topic::TopicName;
use crate::validate::validate_utf8_string;

/// PacketId: a nonzero u16.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PacketId(pub u16);

impl PacketId {
    /// Create a non-zero packet identifier, rejecting zero.
    pub fn new(v: u16) -> Result<Self, ProtoError> {
        if v == 0 {
            return Err(ProtoError::ZeroPacketId);
        }
        Ok(Self(v))
    }

    /// Return the underlying `u16` value.
    pub fn get(self) -> u16 {
        self.0
    }
}

impl TryFrom<u16> for PacketId {
    type Error = ProtoError;
    fn try_from(v: u16) -> Result<Self, ProtoError> {
        Self::new(v)
    }
}

/// Will (retained messages/Wills).
#[derive(Debug, Clone)]
pub struct LastWill {
    /// Will topic name.
    pub topic: TopicName,
    /// Will payload bytes.
    pub payload: Bytes,
    /// Will QoS level.
    pub qos: QoS,
    /// Whether to retain the Will publication.
    pub retain: bool,
    /// Will properties (MQTT 5); empty on MQTT 3.
    pub props: Properties,
}

impl LastWill {
    /// Construct with retain=false and no properties.
    #[must_use]
    pub fn new(topic: TopicName, payload: Bytes, qos: QoS) -> Self {
        Self {
            topic,
            payload,
            qos,
            retain: false,
            props: Properties::new(),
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
    pub fn props(mut self, props: Properties) -> Self {
        self.props = props;
        self
    }
}

/// CONNECT packet.
#[derive(Debug, Clone)]
pub struct Connect {
    /// MQTT protocol version selected by the client.
    pub protocol_version: crate::ProtocolVersion,
    /// Client identifier string.
    pub client_id: String,
    /// Whether to discard any previous session.
    pub clean_start: bool,
    /// Keep-alive interval in seconds.
    pub keep_alive: u16,
    /// Optional username.
    pub username: Option<String>,
    /// Optional binary password.
    pub password: Option<Bytes>,
    /// Optional Last Will.
    pub will: Option<LastWill>,
    /// CONNECT properties (MQTT 5); empty on MQTT 3.
    pub props: Properties,
}

impl Connect {
    /// Construct with clean_start=true, keep_alive=DEFAULT_KEEP_ALIVE, and no credentials/Will/properties.
    #[must_use]
    pub fn new(protocol_version: crate::ProtocolVersion, client_id: impl Into<String>) -> Self {
        Self {
            protocol_version,
            client_id: client_id.into(),
            clean_start: true,
            keep_alive: crate::reason::DEFAULT_KEEP_ALIVE,
            username: None,
            password: None,
            will: None,
            props: Properties::new(),
        }
    }

    /// Set clean start.
    #[must_use]
    pub fn clean_start(mut self, clean: bool) -> Self {
        self.clean_start = clean;
        self
    }

    /// Set keep alive.
    #[must_use]
    pub fn keep_alive(mut self, secs: u16) -> Self {
        self.keep_alive = secs;
        self
    }

    /// Set credentials.
    #[must_use]
    pub fn credentials(mut self, username: impl Into<String>, password: impl Into<Bytes>) -> Self {
        self.username = Some(username.into());
        self.password = Some(password.into());
        self
    }

    /// Set the Will.
    #[must_use]
    pub fn will(mut self, will: LastWill) -> Self {
        self.will = Some(will);
        self
    }

    /// Set properties.
    #[must_use]
    pub fn props(mut self, props: Properties) -> Self {
        self.props = props;
        self
    }

    /// Validate empty client_id semantics (reject empty v3 IDs with cleanSession=0; assign v5 IDs server-side).
    /// Called by the server during handshake; the proto layer only exposes constructed packets.
    pub fn validate_client_id(&self) -> Result<(), ProtoError> {
        if self.client_id.is_empty() {
            match self.protocol_version {
                crate::ProtocolVersion::V311 => {
                    if !self.clean_start {
                        return Err(ProtoError::ClientIdNotValid);
                    }
                }
                crate::ProtocolVersion::V31 => {
                    // Empty v3.1 client_id: server-generated, as in the 3.1.1 empty-ID path.
                }
                crate::ProtocolVersion::V5 => {
                    // v5 permits empty IDs; the server supplies Assigned Client Identifier.
                }
            }
        }
        validate_utf8_string(self.client_id.as_bytes())?;
        Ok(())
    }
}

/// CONNACK.
#[derive(Debug, Clone)]
pub struct Connack {
    /// Whether a previous session was resumed.
    pub session_present: bool,
    /// Connection result reason code.
    pub reason: ReasonCode,
    /// CONNACK properties (MQTT 5); empty on MQTT 3.
    pub props: Properties,
}
