//! ACL-checked publication fanout and bounded online delivery.

use mqtt_proto::packet::Publish;
use mqtt_proto::properties::{Properties, Property, PropertyId};
use mqtt_router::{Recipient, RecipientBuffers};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::auth::{AclDecision, Identity};
use crate::broker_shared::BrokerShared;
use crate::deliver::RoutedPublish;
use crate::error::BrokerError;
use crate::metrics;

mod delivery;
#[cfg(feature = "redb-store")]
mod plan;
#[cfg(test)]
mod tests;
#[cfg(feature = "redb-store")]
pub(super) use delivery::delivery_refused;
pub(super) use delivery::route_one;
#[cfg(feature = "redb-store")]
pub(crate) use plan::{FanoutPost, plan_fanout};

#[cfg(test)]
pub(super) async fn fanout(
    shared: &Arc<BrokerShared>,
    client_id: &str,
    identity: &Identity,
    delivery: &mqtt_proto::Message,
    match_buf: &mut RecipientBuffers,
) -> Result<(), BrokerError> {
    let acl = shared.current_acl();
    fanout_with_acl(shared, client_id, identity, delivery, match_buf, &acl).await
}

/// How a fanout treats a retained-store refusal.
#[derive(Clone, Copy)]
enum RetainedWrite {
    /// The retained write owns the whole publication: on refusal, fan nothing out.
    OwnsPublication,
    /// Retention is only a side effect (Will publication): log the refusal and still route.
    ToleratesQuota,
}

/// Fan out delivery: match routes and write through to retained storage.
pub(super) async fn fanout_with_acl(
    shared: &Arc<BrokerShared>,
    client_id: &str,
    identity: &Identity,
    delivery: &mqtt_proto::Message,
    match_buf: &mut RecipientBuffers,
    acl: &Arc<dyn crate::auth::Acl>,
) -> Result<(), BrokerError> {
    fanout_with(
        shared,
        client_id,
        identity,
        delivery,
        match_buf,
        RetainedWrite::OwnsPublication,
        acl,
    )
    .await
}

/// Will publication tolerates a retained-quota refusal: retention is a side effect of
/// publication, so the retained write is skipped (logged) and the subscribers still
/// receive the Will. Mirrors the existing `AclDenied` tolerance in `will_result`.
pub(super) async fn fanout_will(
    shared: &Arc<BrokerShared>,
    client_id: &str,
    identity: &Identity,
    delivery: &mqtt_proto::Message,
    match_buf: &mut RecipientBuffers,
    acl: &Arc<dyn crate::auth::Acl>,
) -> Result<(), BrokerError> {
    fanout_with(
        shared,
        client_id,
        identity,
        delivery,
        match_buf,
        RetainedWrite::ToleratesQuota,
        acl,
    )
    .await
}

async fn fanout_with(
    shared: &Arc<BrokerShared>,
    client_id: &str,
    identity: &Identity,
    delivery: &mqtt_proto::Message,
    match_buf: &mut RecipientBuffers,
    retained_write: RetainedWrite,
    acl: &Arc<dyn crate::auth::Acl>,
) -> Result<(), BrokerError> {
    #[cfg(feature = "redb-store")]
    if shared.recovery_db().is_some() {
        return fanout_atomic(
            shared,
            client_id,
            identity,
            delivery,
            match_buf,
            retained_write,
            acl,
        )
        .await;
    }
    let publish = prepare_with_acl(shared, identity, delivery, acl)?;
    if delivery.retain {
        let outcome = shared
            .off
            .set_retained(
                &delivery.topic,
                crate::RetainedMessage::from_delivery(
                    delivery,
                    expiry_from_props(&delivery.properties),
                ),
            )
            .await;
        match (retained_write, outcome) {
            (_, Ok(())) => {}
            (RetainedWrite::ToleratesQuota, Err(BrokerError::RetainedQuota)) => {
                metrics::incr_counter("mqtt_retained_quota_rejected_total", &[]);
                tracing::warn!(
                    client_id = %client_id,
                    topic = %delivery.topic,
                    "will retained write refused by quota; routing without retention"
                );
            }
            (RetainedWrite::OwnsPublication, Err(error)) => {
                if matches!(error, BrokerError::RetainedQuota) {
                    metrics::incr_counter("mqtt_retained_quota_rejected_total", &[]);
                }
                return Err(error);
            }
            // ToleratesQuota only swallows the quota refusal; every other store error propagates.
            (RetainedWrite::ToleratesQuota, Err(error)) => return Err(error),
        }
    }
    route_to_recipients(shared, &publish, client_id, match_buf).await
}

/// Commit retained and recipient queue effects in one redb transaction before post effects.
#[cfg(feature = "redb-store")]
async fn fanout_atomic(
    shared: &Arc<BrokerShared>,
    client_id: &str,
    identity: &Identity,
    delivery: &mqtt_proto::Message,
    match_buf: &mut RecipientBuffers,
    retained_write: RetainedWrite,
    acl: &Arc<dyn crate::auth::Acl>,
) -> Result<(), BrokerError> {
    let mode = match retained_write {
        RetainedWrite::OwnsPublication => crate::store::publication::RetainedMode::Required,
        RetainedWrite::ToleratesQuota => crate::store::publication::RetainedMode::Optional,
    };
    let (durable, post) = plan_fanout(shared, client_id, identity, delivery, match_buf, acl, mode)?;
    let mut batch = crate::store::publication::DurableBatch::new(client_id);
    batch.retains.extend(durable.retained);
    batch.offline = durable.offline;
    let outcome = if batch.is_empty() {
        crate::store::publication::BatchOutcome::default()
    } else {
        shared.commit_publication_batch(batch).await?
    };
    if outcome.retained_skipped {
        metrics::incr_counter("mqtt_retained_quota_rejected_total", &[]);
        tracing::warn!(
            client_id = %client_id,
            topic = %delivery.topic,
            "will retained write refused by quota; routing without retention"
        );
    }
    let rejected = outcome.retained_rejected;
    post.finish(shared, &outcome);
    if rejected {
        return Err(BrokerError::RetainedQuota);
    }
    Ok(())
}

async fn route_to_recipients(
    shared: &Arc<BrokerShared>,
    publish: &Publish,
    client_id: &str,
    match_buf: &mut RecipientBuffers,
) -> Result<(), BrokerError> {
    for r in recipients(shared, publish, match_buf, client_id) {
        route_one(shared, publish, r).await?;
    }
    Ok(())
}

pub(super) fn prepare(
    shared: &BrokerShared,
    identity: &Identity,
    delivery: &mqtt_proto::Message,
) -> Result<Publish, BrokerError> {
    let acl = shared.current_acl();
    prepare_with_acl(shared, identity, delivery, &acl)
}

pub(super) fn prepare_with_acl(
    shared: &BrokerShared,
    identity: &Identity,
    delivery: &mqtt_proto::Message,
    acl: &Arc<dyn crate::auth::Acl>,
) -> Result<Publish, BrokerError> {
    let topic = &delivery.topic;
    if crate::sys_topic::is_reserved_topic(topic.as_str()) {
        return Err(BrokerError::AclDenied("reserved system topic"));
    }
    if acl.allow_publish_topic(identity, topic) == AclDecision::Deny {
        return Err(BrokerError::AclDenied("publish denied"));
    }

    metrics::publish_received(delivery.qos);
    metrics::bytes_received(delivery.payload.len() as u64);

    // $SYS system-topic counters: received message count and received bytes.
    shared
        .sys_messages_recv
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    shared.sys_bytes_recv.fetch_add(
        delivery.payload.len() as u64,
        std::sync::atomic::Ordering::Relaxed,
    );

    Ok(Publish {
        topic: topic.clone(),
        packet_id: None,
        qos: delivery.qos,
        dup: false,
        retain: delivery.retain,
        payload: delivery.payload.clone(),
        props: delivery.properties.clone(),
    })
}

pub(super) fn recipients<'a>(
    shared: &BrokerShared,
    publish: &Publish,
    match_buf: &'a mut RecipientBuffers,
    publisher: &'a str,
) -> impl Iterator<Item = &'a Recipient> {
    let started = Instant::now();
    let recipients = shared.router.match_into(&publish.topic, match_buf);
    ::metrics::histogram!("mqtt_route_match_duration_seconds")
        .record(started.elapsed().as_secs_f64());
    recipients
        .iter()
        .filter(move |r| !r.options.no_local || r.client_id != publisher)
}

/// The startup barrier excludes live connections. Resolve every session before writing queues.
pub(super) async fn recovered_deliveries(
    shared: &BrokerShared,
    record: &crate::StoredWill,
) -> Result<Vec<RoutedPublish>, BrokerError> {
    let publish = prepare(shared, &record.identity, &record.message)?;
    let mut matches = RecipientBuffers::new();
    let mut deliveries = Vec::new();
    for r in recipients(shared, &publish, &mut matches, &record.identity.client_id) {
        let delivery =
            RoutedPublish::from_publish(&publish, &r.client_id, r.options, r.sub_ids.clone());
        let client_id = delivery.client_id.clone();
        let stored = shared
            .sessions_off_thread(move |s| s.load_session(&client_id))
            .await?;
        let now = std::time::Instant::now();
        let deliverable = delivery.msg.qos != mqtt_proto::QoS::AtMostOnce
            && stored
                .as_ref()
                .is_some_and(|s| s.expiry_at.is_none_or(|at| at > now))
            && !is_expired(expiry_from_props(&delivery.msg.properties));
        if deliverable {
            deliveries.push(delivery);
        } else {
            crate::metrics::incr_counter("mqtt_offline_dropped_total", &[]);
        }
    }
    Ok(deliveries)
}

/// Calculate the expiry time from the MQTT 5 Message Expiry property (includes queue time; absent means `None`, or no expiration).
pub(super) fn expiry_from_props(props: &Properties) -> Option<Instant> {
    match props.get(PropertyId::MessageExpiryInterval)? {
        Property::MessageExpiryInterval(seconds) => {
            Some(Instant::now() + Duration::from_secs(u64::from(*seconds)))
        }
        _ => None,
    }
}

/// Whether an expiry deadline has already been reached.
pub(super) fn is_expired(expiry_at: Option<Instant>) -> bool {
    expiry_at.is_some_and(|at| at <= Instant::now())
}
