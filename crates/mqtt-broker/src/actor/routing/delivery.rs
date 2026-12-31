//! Online delivery through bounded connection channels, with the persistent offline fallback.

use mqtt_proto::packet::Publish;
use mqtt_router::Recipient;
use std::sync::Arc;

use super::BrokerShared;
use crate::config::OverflowPolicy;
use crate::deliver::RoutedPublish;
use crate::error::BrokerError;
use crate::metrics;
use crate::registry::ConnectionHandle;

/// Deliver to one target connection (apply the overflow policy online; enqueue persistently offline).
pub(crate) async fn route_one(
    shared: &Arc<BrokerShared>,
    publish: &Publish,
    r: &Recipient,
) -> Result<(), BrokerError> {
    let rp = RoutedPublish::from_publish(publish, &r.client_id, r.options, r.sub_ids.clone());
    let handle = shared.registry.get(&r.client_id);
    if super::is_expired(super::expiry_from_props(&rp.msg.properties)) {
        if handle
            .as_ref()
            .is_none_or(|handle| handle.persistent && rp.msg.qos != mqtt_proto::QoS::AtMostOnce)
        {
            metrics::incr_counter("mqtt_offline_dropped_total", &[]);
        }
        return Ok(());
    }
    if handle
        .as_ref()
        .is_some_and(|handle| !handle.fits_outbound(&rp.msg))
    {
        // Discard before queue overflow policy can disconnect or evict a fitting delivery.
        metrics::incr_counter("mqtt_packet_too_large_dropped_total", &[]);
        return Ok(());
    }
    match handle {
        Some(handle) if handle.persistent && rp.msg.qos != mqtt_proto::QoS::AtMostOnce => {
            // The delivery channel only wakes replay; accepted data already belongs to the store.
            if enqueue(shared, rp).await? {
                let _ = handle
                    .cmd_tx
                    .try_send(crate::registry::ConnCmd::ReplayStored);
            } else if matches!(shared.config.overflow_policy, OverflowPolicy::Disconnect) {
                handle.disconnect_slow_consumer(&r.client_id, "offline_queue");
            }
        }
        Some(handle) => deliver_online(&handle, shared, &r.client_id, rp),
        None => {
            enqueue(shared, rp).await?;
        }
    }
    Ok(())
}

/// Persist a delivery for an offline/persistent receiver off the async worker; `true` when the
/// bounded offline queue accepted it.
async fn enqueue(shared: &Arc<BrokerShared>, rp: RoutedPublish) -> Result<bool, BrokerError> {
    let shared = Arc::clone(shared);
    let off = shared.off.clone();
    off.run(move || crate::actor::offline::enqueue_offline(&shared, rp))
        .await
}

/// Deliver online through a bounded channel and its overflow policy; do not block fanout.
pub(super) fn deliver_online(
    handle: &ConnectionHandle,
    shared: &Arc<BrokerShared>,
    client_id: &str,
    rp: RoutedPublish,
) {
    let expiry = super::expiry_from_props(&rp.msg.properties);
    if let Err(reason) = handle.try_deliver_until(rp, expiry) {
        delivery_refused(handle, shared, client_id, reason);
    }
}

pub(crate) fn delivery_refused(
    handle: &ConnectionHandle,
    shared: &BrokerShared,
    client_id: &str,
    reason: crate::registry::DeliveryRefusal,
) {
    use crate::registry::DeliveryRefusal;
    let label = match reason {
        DeliveryRefusal::ByteLimit => "byte_limit",
        DeliveryRefusal::Full => "full",
        DeliveryRefusal::Closed => "closed",
    };
    metrics::outbound_dropped();
    metrics::outbound_refusal(reason);
    if reason != DeliveryRefusal::Closed
        && matches!(shared.config.overflow_policy, OverflowPolicy::Disconnect)
    {
        handle.disconnect_slow_consumer(client_id, label);
    }
}
