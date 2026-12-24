//! Durable offline admission and incremental handoff to protocol exchanges.

use std::sync::Arc;
use std::time::Instant;

use mqtt_codec::MqttCodec;
use mqtt_proto::{Properties, Property, QoS};
use mqtt_router::RecipientBuffers;
use mqtt_session::session::{Action, Event, PersistRecord, Session};
use tokio_util::codec::FramedWrite;

use super::actions::apply;
use super::routing::expiry_from_props;
use crate::auth::Identity;
use crate::broker_shared::BrokerShared;
use crate::config::OverflowPolicy;
use crate::deliver::RoutedPublish;
use crate::error::{BrokerError, BrokerProtocolError};
use crate::metrics;
use crate::store::{OfflineLimits, StoreResult};

pub(super) fn eligible(shared: &BrokerShared, rp: &RoutedPublish) -> StoreResult<bool> {
    let stored = shared.sessions.load_session(&rp.client_id)?;
    if rp.msg.qos == QoS::AtMostOnce
        || stored.is_none_or(|session| session.expiry_at.is_some_and(|at| at <= Instant::now()))
    {
        metrics::incr_counter("mqtt_offline_dropped_total", &[]);
        return Ok(false);
    }
    Ok(true)
}

pub(super) fn limits(shared: &BrokerShared) -> OfflineLimits {
    OfflineLimits {
        max_entries: shared.config.offline_queue_max_entries,
        max_bytes: shared.config.offline_queue_max_bytes,
        drop_old: matches!(shared.config.overflow_policy, OverflowPolicy::DropOld),
    }
}

pub(super) async fn enqueue_recovered(
    shared: &BrokerShared,
    record: &crate::StoredWill,
    deliveries: &[RoutedPublish],
) -> StoreResult<()> {
    let msg = &record.message;
    let expiry = expiry_from_props(&msg.properties);
    if msg.retain {
        match shared
            .off
            .set_retained(
                &msg.topic,
                crate::RetainedMessage::from_delivery(msg, expiry),
            )
            .await
        {
            // A quota refusal drops only the retention; recovered subscribers still get the Will.
            Err(error @ crate::error::BrokerError::RetainedQuota) => {
                crate::metrics::incr_counter("mqtt_retained_quota_rejected_total", &[]);
                tracing::warn!(
                    client_id = %record.identity.client_id,
                    topic = %msg.topic,
                    error = %error,
                    "recovered will retained write refused by quota; routing without retention"
                );
            }
            other => other?,
        }
    }
    if !deliveries.is_empty() {
        let accepted = shared
            .off
            .enqueue_recovered(deliveries, expiry, limits(shared))
            .await?;
        count_recovered(deliveries.len(), accepted);
    }
    Ok(())
}

pub(super) fn count_recovered(total: usize, accepted: usize) {
    metrics::incr_counter_by("mqtt_offline_enqueued_total", &[], accepted as u64);
    metrics::incr_counter_by(
        "mqtt_offline_dropped_total",
        &[],
        total.saturating_sub(accepted) as u64,
    );
}

pub(super) fn enqueue_offline(shared: &Arc<BrokerShared>, rp: RoutedPublish) -> StoreResult<bool> {
    if !eligible(shared, &rp)? {
        return Ok(false);
    }
    let accepted = shared.messages.enqueue_offline(
        &rp.client_id,
        &rp.msg,
        expiry_from_props(&rp.msg.properties),
        limits(shared),
    )?;
    if !accepted {
        metrics::incr_counter("mqtt_offline_dropped_total", &[]);
    } else {
        metrics::incr_counter("mqtt_offline_enqueued_total", &[]);
    }
    Ok(accepted)
}

pub(super) async fn replay_offline<W: tokio::io::AsyncWrite + Unpin>(
    session: &mut Session,
    shared: &Arc<BrokerShared>,
    identity: &Identity,
    write: &mut FramedWrite<W, MqttCodec>,
    match_buf: &mut RecipientBuffers,
) -> StoreResult<()> {
    while session.can_send() {
        let Some(mut entry) = shared.off.next_offline(&identity.client_id).await? else {
            break;
        };
        let now = Instant::now();
        if entry.expiry_at.is_some_and(|at| at <= now) {
            shared
                .off
                .promote_offline(&identity.client_id, entry.sequence, None)
                .await?;
            metrics::incr_counter("mqtt_offline_expired_total", &[]);
            continue;
        }
        entry.message.properties =
            remaining_properties(&entry.message.properties, entry.expiry_at, now);
        if session.validate_outbound(&entry.message).is_err() {
            // Commit the discard before advancing; failure leaves the head owned by storage.
            if !shared
                .off
                .promote_offline(&identity.client_id, entry.sequence, None)
                .await?
            {
                return Err(BrokerError::Protocol(
                    BrokerProtocolError::OfflineDiscardLostOwnership,
                ));
            }
            metrics::incr_counter("mqtt_packet_too_large_dropped_total", &[]);
            continue;
        }
        if !session.can_accept(&entry.message) {
            break;
        }
        let mut actions = session.handle(Event::Send(entry.message), now);
        let index = actions
            .iter()
            .position(|action| matches!(action, Action::Persist(PersistRecord::Outbound(_))))
            .ok_or(BrokerError::Protocol(
                BrokerProtocolError::OfflineHandoffMissingExchange,
            ))?;
        let Action::Persist(PersistRecord::Outbound(state)) = actions.remove(index) else {
            unreachable!()
        };
        if !shared
            .off
            .promote_offline(&identity.client_id, entry.sequence, Some(&state))
            .await?
        {
            return Err(BrokerError::Protocol(
                BrokerProtocolError::OfflineHandoffLostOwnership,
            ));
        }
        if apply(
            actions,
            shared,
            &identity.client_id,
            identity,
            write,
            match_buf,
            session,
        )
        .await?
        .is_some()
        {
            return Err(BrokerError::Protocol(
                BrokerProtocolError::OfflineReplayClosedSession,
            ));
        }
    }
    Ok(())
}

pub(crate) fn remaining_properties(
    props: &Properties,
    expiry: Option<Instant>,
    now: Instant,
) -> Properties {
    props
        .iter()
        .map(|property| match (property, expiry) {
            (Property::MessageExpiryInterval(original), Some(at)) => {
                let seconds = at
                    .saturating_duration_since(now)
                    .as_secs()
                    .min(u64::from(*original));
                Property::MessageExpiryInterval(seconds as u32)
            }
            _ => property.clone(),
        })
        .collect()
}

pub(super) async fn drop_offline_client(shared: &BrokerShared, client_id: &str) -> StoreResult<()> {
    shared.off.clear_offline(client_id).await
}
