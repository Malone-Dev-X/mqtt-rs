//! Subscription admission, shared-filter parsing, and acknowledgements.

use mqtt_codec::MqttCodec;
use mqtt_proto::Packet;
use mqtt_proto::QoS;
use mqtt_proto::TopicFilter;
use mqtt_proto::packet::{
    Suback, SubackEntry, Subscribe, SubscribeOptions, Unsuback, UnsubackReason, Unsubscribe,
};
use mqtt_proto::properties::{Properties, Property, PropertyId};
use mqtt_proto::reason::ReasonCode;
use mqtt_router::SubscribeEntry;
use mqtt_session::Session;
use std::collections::HashSet;
use std::sync::Arc;
use tokio_util::codec::FramedWrite;

use super::actions::send_packet;
use super::lifecycle::snapshot_subscriptions;
use super::retained::{RetainedCtx, deliver_retained};
use crate::auth::{AclDecision, Identity};
use crate::broker_shared::BrokerShared;
use crate::error::BrokerError;

/// Parse the shared-subscription prefix (`$share/<group>/<filter>`, with router `SharedStrategy` semantics).
/// Return `(parsed filter, group name)`. Return `None` for a non-shared subscription or invalid form (empty/wildcard group or empty remainder),
/// which is then handled as an ordinary subscription to preserve permissive behavior.
pub(super) fn split_shared_filter(raw: &str) -> Option<(mqtt_proto::TopicFilter, String)> {
    let rest = raw.strip_prefix("$share/")?;
    let (group, filter) = rest.split_once('/')?;
    if group.is_empty() || group.contains('+') || group.contains('#') || filter.is_empty() {
        return None;
    }
    let filter = mqtt_proto::TopicFilter::new(filter).ok()?;
    Some((filter, group.to_owned()))
}

/// Accepted subscription whose retained messages are delivered after all routes are snapshotted.
struct RetainedDelivery {
    filter: TopicFilter,
    options: SubscribeOptions,
    is_new: bool,
}

/// Handle an inbound subscription: register routes, deliver retained messages, and return SUBACK.
pub(super) async fn handle_subscribe(
    session: &mut Session,
    shared: &Arc<BrokerShared>,
    client_id: &str,
    identity: &Identity,
    sub: Subscribe,
    write: &mut FramedWrite<impl tokio::io::AsyncWrite + Unpin, MqttCodec>,
    acl: &Arc<dyn crate::auth::Acl>,
) -> Result<(), BrokerError> {
    let mut entries = Vec::with_capacity(sub.requests.len());
    let mut retained_deliveries = Vec::new();
    // Snapshot once and update locally so large SUBSCRIBE packets do not rescan the
    // shared trie per request while preserving duplicate/renewal cap semantics.
    let mut client_filters: HashSet<String> = shared
        .router
        .client_filters(client_id)
        .into_iter()
        .collect();
    let generation = shared.registry.get(client_id).map_or(0, |h| h.generation);
    let subscription_id = sub
        .props
        .get(PropertyId::SubscriptionIdentifier)
        .and_then(|property| {
            if let Property::SubscriptionIdentifier(id) = property {
                Some(*id)
            } else {
                None
            }
        });
    for mut req in sub.requests {
        req.options.subscription_id = subscription_id;
        let allowed = acl.allow_subscribe(identity, req.filter.as_str()) == AclDecision::Allow;
        // Per-session subscription limit (max_subscriptions): reject a new filter at the limit to prevent resource exhaustion.
        let is_new = !client_filters.contains(req.filter.as_str());
        let capped = is_new && client_filters.len() >= shared.config.max_subscriptions;
        // SUBACK reason: ACL rejection -> NotAuthorized; limit exceeded -> UnspecifiedError (0x80, shared by v3/v5);
        // otherwise use the granted QoS code (v3 carries the granted QoS).
        let granted = if !allowed {
            ReasonCode::NotAuthorized
        } else if capped {
            ReasonCode::UnspecifiedError
        } else {
            match req.options.qos {
                QoS::AtMostOnce => ReasonCode::Success,
                QoS::AtLeastOnce => ReasonCode::GrantedQoS1,
                QoS::ExactlyOnce => ReasonCode::GrantedQoS2,
                _ => ReasonCode::UnspecifiedError,
            }
        };
        entries.push(SubackEntry { reason: granted });
        if allowed && !capped {
            // The router keys shared routes by parsed filter and group, not the raw `$share/` string.
            let shared_entry = split_shared_filter(req.filter.as_str());
            let (eff_filter, group) = match &shared_entry {
                Some((f, g)) => (f.clone(), Some(g.clone())),
                None => (req.filter.clone(), None),
            };
            // Register the route and deliver retained messages (Retain Handling 0/1/2; `is_new` determines whether retained delivery runs).
            // Match retained messages against the parsed filter: retained slots contain real topics, which never match the original `$share/` string.
            shared.router.subscribe_with_generation(
                SubscribeEntry {
                    client_id: client_id.to_owned(),
                    filter: eff_filter.clone(),
                    options: req.options,
                    shared_group: group,
                },
                generation,
            );
            if is_new {
                client_filters.insert(req.filter.as_str().to_owned());
            }
            retained_deliveries.push(RetainedDelivery {
                filter: eff_filter,
                options: req.options,
                is_new,
            });
        }
    }
    if !retained_deliveries.is_empty() {
        snapshot_subscriptions(shared, client_id).await?;
        for delivery in retained_deliveries {
            deliver_retained(
                &mut RetainedCtx {
                    session,
                    filter: &delivery.filter,
                    options: &delivery.options,
                    is_new: delivery.is_new,
                    identity,
                },
                shared,
                write,
            )
            .await?;
        }
    }
    send_packet(
        write,
        Packet::Suback(Suback {
            packet_id: sub.packet_id,
            entries,
            props: Properties::new(),
        }),
    )
    .await
}

/// Handle an inbound unsubscribe.
pub(super) async fn handle_unsubscribe(
    shared: &Arc<BrokerShared>,
    client_id: &str,
    version: mqtt_proto::ProtocolVersion,
    unsub: Unsubscribe,
    write: &mut FramedWrite<impl tokio::io::AsyncWrite + Unpin, MqttCodec>,
) -> Result<(), BrokerError> {
    let mut changed = false;
    let entries = unsub
        .filters
        .iter()
        .map(|f| {
            // Unsubscribe using the same parsed filter and group key as registration.
            let removed = match split_shared_filter(f.as_str()) {
                Some((eff, group)) => shared.router.unsubscribe(&eff, client_id, Some(&group)),
                None => shared.router.unsubscribe(f, client_id, None),
            };
            changed |= removed;
            let reason = if version == mqtt_proto::ProtocolVersion::V5 && !removed {
                ReasonCode::NoSubscriptionExisted
            } else {
                ReasonCode::Success
            };
            UnsubackReason { reason }
        })
        .collect();
    // No-op unsubscriptions leave the session snapshot unchanged; skip the store write.
    if changed {
        snapshot_subscriptions(shared, client_id).await?;
    }
    send_packet(
        write,
        Packet::Unsuback(Unsuback {
            packet_id: unsub.packet_id,
            entries,
            props: Properties::new(),
        }),
    )
    .await
}
