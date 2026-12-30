//! Persist and restore protocol exchanges without allocating new packet IDs.

use std::time::Instant;

use mqtt_session::{Action, Event, OutboundPhase, PersistRecord, Session};

use crate::broker_shared::BrokerShared;
use crate::metrics;
use crate::store::StoreResult;

pub(super) fn persist(
    shared: &BrokerShared,
    client_id: &str,
    record: PersistRecord,
) -> StoreResult<()> {
    match record {
        PersistRecord::Outbound(state) => shared.messages.put_outbound_state(client_id, &state),
        PersistRecord::Inbound(_, publish) => {
            shared.messages.put_inbound(client_id, &publish)?;
            metrics::inbound_persisted();
            Ok(())
        }
        PersistRecord::ClearOutbound(pid) => shared.messages.clear_outbound(client_id, pid.0),
        PersistRecord::ClearInbound(pid) => shared.messages.clear_inbound(client_id, pid.0),
        _ => Err(crate::error::BrokerError::Store(
            "unknown persistence record".into(),
        )),
    }
}

pub(super) async fn restore_exchanges(
    shared: &BrokerShared,
    client_id: &str,
    session: &mut Session,
) -> StoreResult<Vec<Action>> {
    let now = Instant::now();
    let mut pending = shared.off.list_outbound_state(client_id).await?;
    pending.sort_by_key(|state| state.sequence);
    if !pending.is_empty() {
        metrics::incr_counter("mqtt_inflight_replayed_total", &[]);
    }
    // Oversized stored outbound are dropped from the restore and their packet IDs cleared in one
    // batched off-thread call (no per-item spawn_blocking).
    let mut oversized: Vec<u16> = Vec::new();
    for state in pending {
        let mut message = mqtt_proto::Message::new(
            state.publish.topic.clone(),
            state.publish.payload.clone(),
            state.publish.qos,
        );
        message.retain = state.publish.retain;
        // Aliases are connection scoped and are stripped by Session restoration too.
        message.properties = state
            .publish
            .props
            .iter()
            .filter(|p| p.id() != mqtt_proto::PropertyId::TopicAlias)
            .cloned()
            .collect();
        if state.phase != OutboundPhase::AwaitingPubcomp
            && session.validate_outbound(&message).is_err()
        {
            let pid = state
                .publish
                .packet_id
                .ok_or(crate::error::BrokerError::Protocol(
                    crate::error::BrokerProtocolError::StoredOutboundMissingPacketId,
                ))?;
            oversized.push(pid.0);
            metrics::incr_counter("mqtt_packet_too_large_dropped_total", &[]);
            continue;
        }
        session.restore_outbound(state, now).map_err(|_| {
            crate::error::BrokerError::Protocol(
                crate::error::BrokerProtocolError::StoredOutboundExceedsBudget,
            )
        })?;
    }
    if !oversized.is_empty() {
        #[cfg(feature = "redb-store")]
        if let Some(store) = shared.recovery_db().cloned() {
            let client_id = client_id.to_string();
            shared
                .off
                .run(move || store.clear_outbound_batch(&client_id, &oversized))
                .await?;
        } else {
            shared
                .off
                .clear_outbound_pids(client_id, &oversized)
                .await?;
        }
        #[cfg(not(feature = "redb-store"))]
        shared
            .off
            .clear_outbound_pids(client_id, &oversized)
            .await?;
    }
    for publish in shared.off.list_inbound(client_id).await? {
        session.restore_inbound(publish);
    }
    Ok(session.handle(Event::Reconnect, now))
}

pub(super) async fn clear_exchanges(shared: &BrokerShared, client_id: &str) -> StoreResult<()> {
    #[cfg(feature = "redb-store")]
    if let Some(store) = shared.recovery_db().cloned() {
        let client_id = client_id.to_string();
        return shared
            .off
            .run(move || store.clear_exchanges(&client_id))
            .await;
    }
    shared.off.clear_exchanges(client_id).await
}
