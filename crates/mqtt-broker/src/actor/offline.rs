//! Durable offline admission and incremental handoff to protocol exchanges.

use std::sync::Arc;
use std::time::Instant;

use mqtt_codec::MqttCodec;
use mqtt_proto::{Properties, Property, QoS};
use mqtt_router::RecipientBuffers;
use mqtt_session::{Action, Event, PersistRecord, Session};
use tokio_util::codec::FramedWrite;

use super::actions::apply;
use super::routing::{expiry_from_props, is_expired};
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
        || is_expired(expiry_from_props(&rp.msg.properties))
        || stored.is_none_or(|session| session.expiry_at.is_some_and(|at| at <= Instant::now()))
    {
        metrics::incr_counter("mqtt_offline_dropped_total", &[]);
        return Ok(false);
    }
    Ok(true)
}

pub(crate) fn limits(shared: &BrokerShared) -> OfflineLimits {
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
    #[cfg(feature = "redb-store")]
    if let Some(store) = shared.recovery_db().cloned() {
        return replay_offline_redb(session, shared, identity, write, match_buf, store).await;
    }
    replay_offline_sequential(session, shared, identity, write, match_buf).await
}

async fn replay_offline_sequential<W: tokio::io::AsyncWrite + Unpin>(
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

#[cfg(feature = "redb-store")]
async fn replay_offline_redb<W: tokio::io::AsyncWrite + Unpin>(
    session: &mut Session,
    shared: &Arc<BrokerShared>,
    identity: &Identity,
    write: &mut FramedWrite<W, MqttCodec>,
    match_buf: &mut RecipientBuffers,
    store: crate::store_redb::RedbStore,
) -> StoreResult<()> {
    const MAX_BATCH: usize = 64;
    while session.can_send() {
        let limit = session.send_available().min(MAX_BATCH);
        if limit == 0 {
            break;
        }
        let peek_store = store.clone();
        let peek_client = identity.client_id.clone();
        let entries = shared
            .off
            .run(move || peek_store.peek_offline_batch(&peek_client, limit))
            .await?;
        if entries.is_empty() {
            break;
        }
        let now = Instant::now();
        let mut promotions: Vec<(u64, Option<mqtt_session::StoredOutbound>)> =
            Vec::with_capacity(entries.len());
        let mut actions = Vec::new();
        let mut blocked = false;
        let mut expired = 0u64;
        let mut dropped = 0u64;
        for mut entry in entries {
            if !session.can_send() {
                break;
            }
            let sequence = entry.sequence;
            if entry.expiry_at.is_some_and(|at| at <= now) {
                promotions.push((sequence, None));
                expired += 1;
                continue;
            }
            entry.message.properties =
                remaining_properties(&entry.message.properties, entry.expiry_at, now);
            if session.validate_outbound(&entry.message).is_err() {
                promotions.push((sequence, None));
                dropped += 1;
                continue;
            }
            if !session.can_accept(&entry.message) {
                blocked = true;
                break;
            }
            let mut message_actions = session.handle(Event::Send(entry.message), now);
            let index = message_actions
                .iter()
                .position(|action| matches!(action, Action::Persist(PersistRecord::Outbound(_))))
                .ok_or(BrokerError::Protocol(
                    BrokerProtocolError::OfflineHandoffMissingExchange,
                ))?;
            let Action::Persist(PersistRecord::Outbound(state)) = message_actions.remove(index)
            else {
                unreachable!()
            };
            promotions.push((sequence, Some(state)));
            actions.extend(message_actions);
        }
        if promotions.is_empty() {
            break;
        }
        let has_state = promotions.iter().any(|(_, state)| state.is_some());
        let commit_store = store.clone();
        let commit_client = identity.client_id.clone();
        let applied = shared
            .off
            .run(move || commit_store.promote_offline_batch(&commit_client, &promotions))
            .await?;
        if !applied {
            return Err(BrokerError::Protocol(if has_state {
                BrokerProtocolError::OfflineHandoffLostOwnership
            } else {
                BrokerProtocolError::OfflineDiscardLostOwnership
            }));
        }
        if expired > 0 {
            metrics::incr_counter_by("mqtt_offline_expired_total", &[], expired);
        }
        if dropped > 0 {
            metrics::incr_counter_by("mqtt_packet_too_large_dropped_total", &[], dropped);
        }
        if !actions.is_empty()
            && apply(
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
        if blocked {
            break;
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
                let remaining = at.saturating_duration_since(now);
                let seconds = remaining.as_secs() + u64::from(remaining.subsec_nanos() > 0);
                let seconds = seconds.min(u64::from(*original));
                Property::MessageExpiryInterval(seconds as u32)
            }
            _ => property.clone(),
        })
        .collect()
}

pub(super) async fn drop_offline_client(shared: &BrokerShared, client_id: &str) -> StoreResult<()> {
    shared.off.clear_offline(client_id).await
}
