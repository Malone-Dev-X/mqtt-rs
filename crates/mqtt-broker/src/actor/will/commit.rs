use super::*;
use crate::actor::{offline, routing};
use crate::deliver::RoutedPublish;
use crate::store_redb::notifications::{Notification, NotificationKind, NotificationLimits};
use crate::store_redb::will_commit::{Admission, WillCommit, WillTarget};

pub(in crate::actor) async fn saved(
    shared: &BrokerShared,
    record: &StoredWill,
) -> StoreResult<bool> {
    let thread = shared
        .recovery_db_thread()
        .ok_or_else(|| BrokerError::Store("joint Will store unavailable".into()))?;
    thread.has_will(record).await
}

pub(super) async fn resolve(
    shared: &Arc<BrokerShared>,
    record: &StoredWill,
    acl: Option<&Arc<dyn Acl>>,
) -> StoreResult<()> {
    let thread = shared
        .recovery_db_thread()
        .ok_or_else(|| BrokerError::Store("joint Will store unavailable".into()))?;
    if !thread.has_will(record).await? {
        return Ok(());
    }
    let targets = match plan(shared, record, acl).await {
        Ok(targets) => targets,
        Err(error @ BrokerError::AclDenied(_)) => {
            super::will_result(&record.identity, Err(error))?;
            return thread.cancel_will(record).await;
        }
        Err(error) => return Err(error),
    };
    let expiry = routing::expiry_from_props(&record.message.properties);
    let result = thread
        .commit_will(
            record,
            &targets,
            expiry,
            offline::limits(shared),
            NotificationLimits {
                max_entries: shared.config.will_outbox_max_entries,
                max_bytes: shared.config.will_outbox_max_bytes,
                drop_old: matches!(
                    shared.config.overflow_policy,
                    crate::OverflowPolicy::DropOld
                ),
            },
        )
        .await?;
    if let WillCommit::Committed(statuses) = result {
        shared.pending_wills.wake.notify_one();
        for (target, status) in targets.iter().zip(statuses) {
            let n = &target.notification;
            if matches!(n.kind, NotificationKind::Durable) {
                offline::count_recovered(1, usize::from(status == Admission::Accepted));
            }
            let reason = match status {
                Admission::Accepted | Admission::Stale => continue,
                Admission::QueueFull => "offline_queue",
                Admission::OutboxFull => {
                    crate::metrics::incr_counter("mqtt_will_outbox_refusals_total", &[]);
                    "will_outbox"
                }
            };
            if matches!(
                shared.config.overflow_policy,
                crate::OverflowPolicy::Disconnect
            ) && let Some(handle) = shared.registry.get(&n.client_id)
                && handle.generation == n.generation
                && handle.principal == n.principal
                && !matches!(n.kind, NotificationKind::Live { instance, .. } if instance != handle.instance_id)
            {
                handle.disconnect_slow_consumer(&n.client_id, reason);
            }
        }
    }
    Ok(())
}

pub(in crate::actor) async fn boot(shared: &BrokerShared) -> StoreResult<u64> {
    if let Some(id) = shared.pending_wills.boot.get() {
        return Ok(*id);
    }
    let thread = shared
        .recovery_db_thread()
        .ok_or_else(|| BrokerError::Store("joint Will store unavailable".into()))?;
    let id = thread.allocate_generation().await?;
    let _ = shared.pending_wills.boot.set(id);
    Ok(*shared.pending_wills.boot.get().unwrap_or(&id))
}

async fn plan(
    shared: &Arc<BrokerShared>,
    record: &StoredWill,
    acl: Option<&Arc<dyn Acl>>,
) -> StoreResult<Vec<WillTarget>> {
    let fallback;
    let acl = match acl {
        Some(acl) => acl,
        None => {
            fallback = shared.current_acl();
            &fallback
        }
    };
    let publish = routing::prepare_with_acl(shared, &record.identity, &record.message, acl)?;
    let mut matches = mqtt_router::RecipientBuffers::new();
    let mut targets = Vec::new();
    for r in routing::recipients(shared, &publish, &mut matches, &record.identity.client_id) {
        let routed =
            RoutedPublish::from_publish(&publish, &r.client_id, r.options, r.sub_ids.clone());
        let handle = shared.registry.get(&r.client_id);
        if handle
            .as_ref()
            .is_some_and(|h| h.generation != r.generation || !h.fits_outbound(&routed.msg))
        {
            continue;
        }
        let (principal, kind) = match handle {
            Some(h) if !h.persistent || routed.msg.qos == mqtt_proto::QoS::AtMostOnce => (
                h.principal,
                NotificationKind::Live {
                    boot: boot(shared).await?,
                    instance: h.instance_id,
                    message: routed.msg.clone(),
                    expiry: routing::expiry_from_props(&routed.msg.properties),
                },
            ),
            _ => {
                if !offline::eligible(shared, &routed)? {
                    continue;
                }
                let client_id = r.client_id.clone();
                let Some(session) = shared
                    .sessions_off_thread(move |s| s.load_session(&client_id))
                    .await?
                else {
                    continue;
                };
                if session.generation != r.generation {
                    continue;
                }
                let Some(principal) = session.principal else {
                    continue;
                };
                (principal, NotificationKind::Durable)
            }
        };
        targets.push(WillTarget {
            notification: Notification {
                client_id: r.client_id.clone(),
                principal,
                generation: r.generation,
                // The writer assigns versions in commit order, including after a queue drains.
                version: 0,
                kind,
            },
            message: routed.msg,
        });
    }
    Ok(targets)
}
