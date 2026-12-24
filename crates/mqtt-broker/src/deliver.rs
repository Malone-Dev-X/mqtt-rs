//! Delivery structures and QoS adjustment (delivery QoS = min(publish QoS, subscription QoS)).

use mqtt_proto::Message;
use mqtt_proto::packet::{Publish, SubscribeOptions};
use mqtt_proto::properties::Property;
use mqtt_proto::qos::QoS;

use crate::store::RetainedMessage;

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
    #[must_use]
    pub fn from_publish(
        publish: &Publish,
        client_id: &str,
        options: SubscribeOptions,
        sub_ids: Vec<u32>,
    ) -> Self {
        let qos = publish.qos.min(options.qos);
        let mut props = publish.props.clone();
        // v5: include all Subscription Identifiers when PUBLISH matches multiple subscriptions.
        for id in &sub_ids {
            let _ = props.insert(Property::SubscriptionIdentifier(*id));
        }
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
    #[must_use]
    pub fn from_retained(
        retained: &RetainedMessage,
        client_id: &str,
        options: SubscribeOptions,
        sub_ids: Vec<u32>,
    ) -> Self {
        let qos = QoS::from_bits(retained.qos).unwrap_or(QoS::AtMostOnce);
        let mut properties = retained.properties.clone();
        for id in &sub_ids {
            let _ = properties.insert(Property::SubscriptionIdentifier(*id));
        }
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
