//! Delivery structures and QoS adjustment (delivery QoS = min(publish QoS, subscription QoS)).

use mqtt_proto::Message;
use mqtt_proto::QoS;
use mqtt_proto::packet::{Publish, SubscribeOptions};
use mqtt_proto::properties::{Properties, Property, PropertyId};

use crate::store::RetainedMessage;

fn delivery_properties(source: &Properties, sub_ids: &[u32]) -> Properties {
    let mut props = Properties::new();
    for property in source.iter() {
        if property.id() != PropertyId::SubscriptionIdentifier {
            let _ = props.insert(property.clone());
        }
    }
    for id in sub_ids {
        let _ = props.insert(Property::SubscriptionIdentifier(*id));
    }
    props
}

/// Routed publication with adjusted QoS, subscription options, and matching subscription IDs.
#[derive(Debug, Clone)]
pub struct RoutedPublish {
    /// Core delivery semantics (SSOT: `mqtt_proto::Message`).
    pub msg: Message,
    /// Whether this is retained delivery triggered by a new subscription.
    pub is_retained_delivery: bool,
    /// Matching subscription options (No Local / RAP / Retain Handling).
    pub options: SubscribeOptions,
    /// Target client_id.
    pub client_id: String,
    /// All matching v5 Subscription Identifiers (multiple matches, multiple IDs).
    pub sub_ids: Vec<u32>,
}

impl RoutedPublish {
    /// Construct from PUBLISH (adjust QoS to subscription; inject matching v5 Subscription Identifiers).
    ///
    /// Any pre-existing Subscription Identifier properties are discarded so only server-assigned IDs remain.
    #[must_use]
    pub fn from_publish(
        publish: &Publish,
        client_id: &str,
        options: SubscribeOptions,
        sub_ids: Vec<u32>,
    ) -> Self {
        let qos = publish.qos.min(options.qos);
        // v5: include all matching Subscription Identifiers, never client-supplied values.
        let props = delivery_properties(&publish.props, &sub_ids);
        // Live-delivery retain: always 0 in v3; v5 Retain As Published preserves the original bit.
        let retain = if options.retain_as_published {
            publish.retain
        } else {
            false
        };
        Self {
            msg: Message::new(publish.topic.clone(), publish.payload.clone(), qos)
                .retain(retain)
                .properties(props),
            is_retained_delivery: false,
            options,
            client_id: client_id.to_owned(),
            sub_ids,
        }
    }

    /// Construct from a retained message (new-subscription delivery).
    ///
    /// Any pre-existing Subscription Identifier properties are discarded so only server-assigned IDs remain.
    #[must_use]
    pub fn from_retained(
        retained: &RetainedMessage,
        client_id: &str,
        options: SubscribeOptions,
        sub_ids: Vec<u32>,
    ) -> Self {
        let qos = QoS::from_bits(retained.qos).unwrap_or(QoS::AtMostOnce);
        let properties = delivery_properties(&retained.properties, &sub_ids);
        Self {
            msg: Message::new(
                retained.topic.clone(),
                retained.payload.clone(),
                qos.min(options.qos),
            )
            .retain(true)
            .properties(properties),
            is_retained_delivery: true,
            options,
            client_id: client_id.to_owned(),
            sub_ids,
        }
    }
}

#[cfg(test)]
mod tests;
