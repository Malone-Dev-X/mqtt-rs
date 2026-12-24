//! Background expiry of persistent sessions and stored messages.

use std::sync::Arc;
use std::time::Instant;

use crate::broker_shared::BrokerShared;
use crate::metrics;
use crate::store::StoreResult;

/// Discard an expired session (Session Expiry): remove the session, clear its offline queue, and unsubscribe it from the router.
async fn drop_expired_session(shared: &BrokerShared, client_id: &str) -> StoreResult<()> {
    super::ownership::destroy(shared, client_id).await?;
    metrics::incr_counter("mqtt_expired_sessions_dropped_total", &[]);
    Ok(())
}

/// Result of one background sweep pass (Message Expiry purge; ADR-0011).
#[derive(Debug, Default, Clone, Copy)]
pub struct SweepCounts {
    /// Expired sessions removed.
    pub sessions: usize,
    /// Expired offline messages removed.
    pub offline_msgs: usize,
    /// Expired retained messages removed.
    pub retained_msgs: usize,
}

/// One background sweep pass for expired sessions, offline messages, and retained messages (ADR-0011).
/// Pure apart from metrics; inject time through `now`. Never remove `expiry=None` (unlimited MQTT 3 / MQTT 5 value 0xFFFFFFFF).
/// Blocking store I/O runs off the async worker (expiry sweep is a periodic cold-path burst).
pub async fn sweep_once(shared: &BrokerShared, now: Instant) -> StoreResult<SweepCounts> {
    let session_ids = shared
        .sessions_off_thread(move |s| s.expired_sessions(now))
        .await?;
    let mut sessions = 0;
    for cid in &session_ids {
        // A scan is only a hint: admission may have replaced this session in the meantime.
        let Some(_lease) = shared.registry.try_admission(cid) else {
            continue;
        };
        if shared.registry.get(cid).is_some() {
            continue;
        }
        let cid = cid.clone();
        let load_id = cid.clone();
        if !shared
            .sessions_off_thread(move |s| s.load_session(&load_id))
            .await?
            .is_some_and(|stored| stored.expiry_at.is_some_and(|at| at <= now))
        {
            continue;
        }
        drop_expired_session(shared, &cid).await?;
        sessions += 1;
    }
    let offline_msgs = shared.off.purge_expired_offline(now).await?;
    metrics::incr_counter_by(
        "mqtt_offline_expired_purged_total",
        &[],
        offline_msgs as u64,
    );
    let retained_msgs = shared.off.purge_expired_retained(now).await?;
    metrics::incr_counter_by(
        "mqtt_retained_expired_purged_total",
        &[],
        retained_msgs as u64,
    );
    // Enumerating only on sweeps/startup keeps telemetry out of publication writes.
    shared.sessions_off_thread(|s| s.list_sessions()).await?;
    Ok(SweepCounts {
        sessions,
        offline_msgs,
        retained_msgs,
    })
}

/// Background expiry sweep (Session Expiry and Message Expiry purge; ADR-0011): scan periodically and remove elapsed `expiry_at`/`expiry` values.
/// Never remove `None` (unlimited MQTT 3 / MQTT 5 value 0xFFFFFFFF).
pub async fn expiry_sweep_loop(shared: Arc<BrokerShared>, interval: std::time::Duration) {
    let mut ticker = tokio::time::interval(interval);
    loop {
        ticker.tick().await;
        if let Err(error) = sweep_once(&shared, Instant::now()).await {
            tracing::error!(%error, "expiry sweep failed");
        }
    }
}
