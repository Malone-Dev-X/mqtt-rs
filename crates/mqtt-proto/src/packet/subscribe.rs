//! SUBSCRIBE/UNSUBSCRIBE and their acknowledgement packet definitions.

use alloc::vec::Vec;

use crate::error::ProtoError;
use crate::packet::PacketId;
use crate::properties::Properties;
use crate::qos::QoS;
use crate::reason::ReasonCode;
use crate::topic::TopicFilter;

/// Subscription options, including MQTT 5 flags.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SubscribeOptions {
    /// Requested maximum QoS for message delivery.
    pub qos: QoS,
    /// Whether to suppress delivery of this client's own publications.
    pub no_local: bool,
    /// Whether delivered messages keep the publisher's RETAIN flag.
    pub retain_as_published: bool,
    /// Retain Handling 0/1/2.
    pub retain_handling: u8,
    /// Optional v5 Subscription Identifier.
    pub subscription_id: Option<u32>,
}

impl SubscribeOptions {
    /// Validate MQTT 5 subscription options before encoding or accepting a filter.
    ///
    /// # Errors
    /// Reserved Retain Handling values and No Local on shared filters are invalid.
    pub fn validate_for(&self, filter: &TopicFilter) -> Result<(), ProtoError> {
        if self.retain_handling > 2 || (self.no_local && filter.as_str().starts_with("$share/")) {
            return Err(ProtoError::Malformed(
                crate::error::MalformedErrorDetail::InvalidSubscriptionOptions,
            ));
        }
        Ok(())
    }

    /// Default subscription options for the given QoS (no_local=false, retain_as_published=false,
    /// retain_handling=0, no subscription identifier).
    #[must_use]
    pub fn new(qos: QoS) -> Self {
        Self {
            qos,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
            subscription_id: None,
        }
    }

    /// Set No Local (do not deliver this client's publications to itself).
    #[must_use]
    pub fn no_local(mut self) -> Self {
        self.no_local = true;
        self
    }

    /// Set Retain As Published (preserve the original retain flag on delivery).
    #[must_use]
    pub fn retain_as_published(mut self) -> Self {
        self.retain_as_published = true;
        self
    }

    /// Set Retain Handling (0=always send, 1=new subscriptions only, 2=never send).
    #[must_use]
    pub fn retain_handling(mut self, v: u8) -> Self {
        self.retain_handling = v;
        self
    }

    /// Set the v5 Subscription Identifier.
    #[must_use]
    pub fn subscription_id(mut self, id: u32) -> Self {
        self.subscription_id = Some(id);
        self
    }
}

/// One subscription request in SUBSCRIBE.
///
/// Subscription Identifier is stored in `options.subscription_id` (SSOT).
#[derive(Debug, Clone)]
pub struct SubRequest {
    /// Validated topic filter.
    pub filter: TopicFilter,
    /// Subscription options for this filter.
    pub options: SubscribeOptions,
}

/// SUBSCRIBE (fixed-header flags must be 0010).
#[derive(Debug, Clone)]
pub struct Subscribe {
    /// Packet identifier for the request.
    pub packet_id: PacketId,
    /// Subscription requests in order.
    pub requests: Vec<SubRequest>,
    /// MQTT 5 properties; empty on MQTT 3.
    pub props: Properties,
}

/// One SUBACK result.
#[derive(Debug, Clone)]
pub struct SubackEntry {
    /// Granted QoS or rejection reason.
    pub reason: ReasonCode,
}

/// SUBACK.
#[derive(Debug, Clone)]
pub struct Suback {
    /// Packet identifier matching the SUBSCRIBE.
    pub packet_id: PacketId,
    /// Per-filter grant or rejection entries.
    pub entries: Vec<SubackEntry>,
    /// MQTT 5 properties; empty on MQTT 3.
    pub props: Properties,
}

/// UNSUBSCRIBE (fixed-header flags must be 0010).
#[derive(Debug, Clone)]
pub struct Unsubscribe {
    /// Packet identifier for the request.
    pub packet_id: PacketId,
    /// Topic filters to remove.
    pub filters: Vec<TopicFilter>,
    /// MQTT 5 properties; empty on MQTT 3.
    pub props: Properties,
}

/// One UNSUBACK result.
#[derive(Debug, Clone)]
pub struct UnsubackReason {
    /// Per-filter unsubscription reason (MQTT 5).
    pub reason: ReasonCode,
}

/// UNSUBACK.
#[derive(Debug, Clone)]
pub struct Unsuback {
    /// Packet identifier matching the UNSUBSCRIBE.
    pub packet_id: PacketId,
    /// Per-filter unsubscription results.
    pub entries: Vec<UnsubackReason>,
    /// MQTT 5 properties; empty on MQTT 3.
    pub props: Properties,
}
