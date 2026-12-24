//! A single bounded scanner owns notification attempts, never message replay.
use super::*;
use crate::registry::ConnCmd;
use crate::store_redb::notifications::NotificationKind;

pub(super) async fn start(shared: &Arc<BrokerShared>) -> StoreResult<()> {
    if shared.recovery_db().is_none() {
        return Ok(());
    }
    commit::boot(shared).await?;
    if shared.pending_wills.dispatcher.set(()).is_err() {
        return Ok(());
    }
    // Complete the first notification scan before returning; the spawned loop then
    // stays Weak-only while idle, so dropping the last broker handle releases its
    // redb file without racing an in-progress startup scan.
    let mut cursor = None;
    if let Err(error) = dispatch_once(shared, &mut cursor).await {
        tracing::error!(%error, "Will notification dispatch failed");
    }
    let weak = Arc::downgrade(shared);
    let wake = shared.pending_wills.wake.clone();
    let mut shutdown = shared.shutdown.subscribe();
    tokio::spawn(async move {
        loop {
            if *shutdown.borrow_and_update() {
                return;
            }
            if cursor.is_none() {
                tokio::select! {
                    _ = shutdown.changed() => return,
                    _ = wake.notified() => {}
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
                if *shutdown.borrow_and_update() {
                    return;
                }
            }
            let Some(shared) = weak.upgrade() else {
                return;
            };
            if let Err(error) = dispatch_once(&shared, &mut cursor).await {
                tracing::error!(%error, "Will notification dispatch failed");
            }
            drop(shared);
        }
    });
    Ok(())
}

pub(in crate::actor) async fn ack_hint(
    shared: &BrokerShared,
    hint: &mut Option<(String, u64, u64)>,
) {
    let Some((key, generation, version)) = hint.as_ref() else {
        return;
    };
    let Some(thread) = shared.recovery_db_thread() else {
        return;
    };
    match thread.ack_notification(key, *generation, *version).await {
        Ok(_) => {
            *hint = None;
        }
        Err(error) => tracing::error!(%error, "Will notification acknowledgment failed"),
    }
}

pub(in crate::actor) async fn dispatch_once(
    shared: &BrokerShared,
    cursor: &mut Option<String>,
) -> StoreResult<()> {
    let Some(thread) = shared.recovery_db_thread() else {
        return Ok(());
    };
    let rows = thread.notification_batch(cursor.as_deref(), 128).await?;
    if rows.is_empty() {
        *cursor = None;
        return Ok(());
    }
    for (key, n) in rows {
        match n.kind {
            NotificationKind::Durable => {
                let client_id = n.client_id.clone();
                let session = shared
                    .sessions_off_thread(move |s| s.load_session(&client_id))
                    .await?;
                if session.is_none_or(|s| {
                    s.generation != n.generation
                        || s.principal.as_deref() != Some(&n.principal)
                        || s.expiry_at
                            .is_some_and(|at| at <= std::time::Instant::now())
                }) {
                    thread
                        .discard_notification(&key, n.generation, n.version)
                        .await?;
                } else if !thread
                    .ack_notification(&key, n.generation, n.version)
                    .await?
                    && let Some(handle) = shared.registry.get(&n.client_id)
                    && handle.generation == n.generation
                    && handle.principal == n.principal
                {
                    let _ = handle.cmd_tx.try_send(ConnCmd::ReplayWill {
                        key: key.clone(),
                        generation: n.generation,
                        version: n.version,
                    });
                }
            }
            NotificationKind::Live {
                boot,
                instance,
                mut message,
                expiry,
            } => {
                let handle = shared.registry.get(&n.client_id).filter(|h| {
                    h.instance_id == instance
                        && h.generation == n.generation
                        && h.principal == n.principal
                });
                if boot != commit::boot(shared).await?
                    || expiry.is_some_and(|at| at <= std::time::Instant::now())
                    || handle.is_none()
                {
                    thread
                        .discard_notification(&key, n.generation, n.version)
                        .await?;
                } else if thread.claim_live(&key).await?.is_some()
                    && let Some(handle) = handle
                {
                    message.properties = crate::actor::offline::remaining_properties(
                        &message.properties,
                        expiry,
                        std::time::Instant::now(),
                    );
                    let routed = crate::deliver::RoutedPublish {
                        options: mqtt_proto::SubscribeOptions::new(message.qos),
                        msg: message,
                        client_id: n.client_id.clone(),
                        sub_ids: Vec::new(),
                        is_retained_delivery: false,
                    };
                    if let Err(reason) = handle.try_deliver_until(routed, expiry) {
                        crate::actor::routing::delivery_refused(
                            &handle,
                            shared,
                            &n.client_id,
                            reason,
                        );
                    }
                }
            }
        }
        *cursor = Some(key);
    }
    Ok(())
}
