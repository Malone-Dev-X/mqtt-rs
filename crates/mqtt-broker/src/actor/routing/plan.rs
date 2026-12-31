//! Durable fanout planning and post-commit delivery for the atomic redb path.

use std::sync::Arc;

use mqtt_proto::{Message, QoS};
use mqtt_router::RecipientBuffers;

use super::delivery::deliver_online;
use super::{expiry_from_props, prepare_with_acl, recipients};
use crate::actor::offline;
use crate::auth::Identity;
use crate::broker_shared::BrokerShared;
use crate::config::OverflowPolicy;
use crate::error::BrokerError;
use crate::metrics;
use crate::registry::ConnectionHandle;
use crate::store::publication::{BatchOutcome, OfflineWrite, RetainedMode, RetainedOp};
use crate::store::{RetainedLimits, RetainedMessage};

/// Durable side of one fanout, staged into the publication batch.
pub(crate) struct DurableFanout {
    /// Retained mutation when the publication sets or clears retention.
    pub(crate) retained: Option<RetainedOp>,
    /// Offline/persistent-recipient queue attempts.
    pub(crate) offline: Vec<OfflineWrite>,
}

struct OfflinePost {
    client_id: String,
    handle: Option<ConnectionHandle>,
}

struct OnlineTarget {
    client_id: String,
    handle: ConnectionHandle,
    routed: crate::deliver::RoutedPublish,
}

/// Non-durable fanout effects applied only after the publication commit succeeds.
pub(crate) struct FanoutPost {
    offline: Vec<OfflinePost>,
    online: Vec<OnlineTarget>,
}

/// Plan recipients and retained mutation for one deliver action without writing yet.
pub(crate) fn plan_fanout(
    shared: &Arc<BrokerShared>,
    publisher: &str,
    identity: &Identity,
    delivery: &Message,
    match_buf: &mut RecipientBuffers,
    acl: &Arc<dyn crate::auth::Acl>,
    retained_mode: RetainedMode,
) -> Result<(DurableFanout, FanoutPost), BrokerError> {
    let publish = prepare_with_acl(shared, identity, delivery, acl)?;
    let retained = delivery.retain.then(|| RetainedOp {
        topic: delivery.topic.clone(),
        message: RetainedMessage::from_delivery(delivery, expiry_from_props(&delivery.properties)),
        mode: retained_mode,
        limits: RetainedLimits {
            max_entries: shared.config.retained_max_entries,
            max_bytes: shared.config.retained_max_bytes,
        },
    });
    let offline_limits = offline::limits(shared);
    let mut offline = Vec::new();
    let mut offline_post = Vec::new();
    let mut online = Vec::new();
    for recipient in recipients(shared, &publish, match_buf, publisher) {
        let routed = crate::deliver::RoutedPublish::from_publish(
            &publish,
            &recipient.client_id,
            recipient.options,
            recipient.sub_ids.clone(),
        );
        let handle = shared.registry.get(&recipient.client_id);
        let expiry_at = expiry_from_props(&routed.msg.properties);
        if super::is_expired(expiry_at) {
            if handle
                .as_ref()
                .is_none_or(|handle| handle.persistent && routed.msg.qos != QoS::AtMostOnce)
            {
                metrics::incr_counter("mqtt_offline_dropped_total", &[]);
            }
            continue;
        }
        if handle
            .as_ref()
            .is_some_and(|handle| !handle.fits_outbound(&routed.msg))
        {
            metrics::incr_counter("mqtt_packet_too_large_dropped_total", &[]);
            continue;
        }
        let client_id = recipient.client_id.clone();
        match handle {
            Some(handle) if handle.persistent && routed.msg.qos != QoS::AtMostOnce => {
                offline.push(OfflineWrite {
                    client_id: client_id.clone(),
                    expiry_at,
                    limits: offline_limits,
                    message: routed.msg,
                });
                offline_post.push(OfflinePost {
                    client_id,
                    handle: Some(handle),
                });
            }
            Some(handle) => online.push(OnlineTarget {
                client_id,
                handle,
                routed,
            }),
            None => {
                offline.push(OfflineWrite {
                    client_id: client_id.clone(),
                    expiry_at,
                    limits: offline_limits,
                    message: routed.msg,
                });
                offline_post.push(OfflinePost {
                    client_id,
                    handle: None,
                });
            }
        }
    }
    Ok((
        DurableFanout { retained, offline },
        FanoutPost {
            offline: offline_post,
            online,
        },
    ))
}

impl FanoutPost {
    /// Apply post-commit wakes, slow-consumer disconnects, online deliveries, and metrics.
    pub(crate) fn finish(self, shared: &Arc<BrokerShared>, outcome: &BatchOutcome) {
        if outcome.retained_rejected {
            metrics::incr_counter("mqtt_retained_quota_rejected_total", &[]);
            return;
        }
        for (index, target) in self.offline.into_iter().enumerate() {
            let accepted = outcome
                .offline_accepted
                .get(index)
                .copied()
                .unwrap_or(false);
            if accepted {
                metrics::incr_counter("mqtt_offline_enqueued_total", &[]);
                if let Some(handle) = target.handle {
                    let _ = handle
                        .cmd_tx
                        .try_send(crate::registry::ConnCmd::ReplayStored);
                }
            } else {
                metrics::incr_counter("mqtt_offline_dropped_total", &[]);
                if let Some(handle) = target.handle
                    && matches!(shared.config.overflow_policy, OverflowPolicy::Disconnect)
                {
                    handle.disconnect_slow_consumer(&target.client_id, "offline_queue");
                }
            }
        }
        for target in self.online {
            deliver_online(&target.handle, shared, &target.client_id, target.routed);
        }
    }
}
