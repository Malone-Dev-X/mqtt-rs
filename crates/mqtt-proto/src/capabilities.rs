//! Optional server features announced by MQTT 5 CONNACK.

use crate::{Properties, Property, QoS, ReasonCode, SubscribeOptions, TopicFilter};

/// Connection-scoped server capabilities; absent properties permit every feature.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerCapabilities {
    /// Maximum QoS accepted for PUBLISH.
    pub maximum_qos: QoS,
    /// Whether retained messages are supported.
    pub retain_available: bool,
    /// Whether `+` and `#` subscription filters are supported.
    pub wildcard_subscription_available: bool,
    /// Whether Subscription Identifiers are supported.
    pub subscription_identifier_available: bool,
    /// Whether shared subscriptions are supported.
    pub shared_subscription_available: bool,
}

impl Default for ServerCapabilities {
    fn default() -> Self {
        Self::unrestricted()
    }
}

impl ServerCapabilities {
    /// MQTT 5 defaults, also used for connections without capability negotiation.
    #[must_use]
    pub const fn unrestricted() -> Self {
        Self {
            maximum_qos: QoS::ExactlyOnce,
            retain_available: true,
            wildcard_subscription_available: true,
            subscription_identifier_available: true,
            shared_subscription_available: true,
        }
    }

    /// Read a CONNACK property set already validated by the codec.
    #[must_use]
    pub fn from_connack(props: &Properties) -> Self {
        let mut capabilities = Self::unrestricted();
        for prop in props.iter() {
            match prop {
                Property::MaximumQoS(0) => capabilities.maximum_qos = QoS::AtMostOnce,
                Property::MaximumQoS(1) => capabilities.maximum_qos = QoS::AtLeastOnce,
                Property::RetainAvailable(value) => capabilities.retain_available = *value,
                Property::WildcardSubscriptionAvailable(value) => {
                    capabilities.wildcard_subscription_available = *value;
                }
                Property::SubscriptionIdentifierAvailable(value) => {
                    capabilities.subscription_identifier_available = *value;
                }
                Property::SharedSubscriptionAvailable(value) => {
                    capabilities.shared_subscription_available = *value;
                }
                _ => {}
            }
        }
        capabilities
    }

    /// Validate a client PUBLISH without changing its requested delivery semantics.
    pub fn validate_publish(&self, qos: QoS, retain: bool) -> Result<(), ReasonCode> {
        if qos.bits() > self.maximum_qos.bits() {
            return Err(ReasonCode::QoSNotSupported);
        }
        if retain && !self.retain_available {
            return Err(ReasonCode::RetainNotSupported);
        }
        Ok(())
    }

    /// Validate optional subscription features; Maximum QoS only limits PUBLISH.
    pub fn validate_subscribe(
        &self,
        filter: &TopicFilter,
        options: &SubscribeOptions,
    ) -> Result<(), ReasonCode> {
        if !self.shared_subscription_available && filter.as_str().starts_with("$share/") {
            return Err(ReasonCode::SharedSubscriptionsNotSupported);
        }
        if !self.wildcard_subscription_available
            && (filter.has_single_wildcard() || filter.has_multi_wildcard())
        {
            return Err(ReasonCode::WildcardSubscriptionsNotSupported);
        }
        if !self.subscription_identifier_available && options.subscription_id.is_some() {
            return Err(ReasonCode::SubscriptionIdsNotSupported);
        }
        Ok(())
    }
}
