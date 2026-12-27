//! Will delay and publication after abnormal disconnection.

use mqtt_proto::ProtocolVersion;
use mqtt_proto::packet::LastWill;
use mqtt_proto::properties::{Properties, Property, PropertyId};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time;

use super::routing::fanout_will;
use crate::auth::{Acl, Identity};
use crate::broker_shared::BrokerShared;
use crate::error::BrokerError;
use crate::store::{StoreResult, StoredWill};

#[derive(Default)]
pub(crate) struct PendingWills {
    recovered: tokio::sync::OnceCell<()>,
    // Recovery stops on the first error, so at most one routed Will awaits deletion.
    recovery_delete: Mutex<Option<String>>,
    entries: Mutex<HashMap<String, PendingWill>>,
    #[cfg(feature = "redb-store")]
    boot: std::sync::OnceLock<u64>,
    #[cfg(feature = "redb-store")]
    dispatcher: std::sync::OnceLock<()>,
    #[cfg(feature = "redb-store")]
    wake: Arc<tokio::sync::Notify>,
}

struct PendingWill {
    record: Arc<StoredWill>,
    routed: bool,
    saved: SaveState,
    deadline: time::Instant,
    /// ACL captured with a live connection; recovered persistent Wills use the active policy.
    acl: Option<Arc<dyn Acl>>,
    _cancel: oneshot::Sender<()>,
}

#[derive(Clone, Copy)]
enum SaveState {
    Durable,
    Volatile,
    #[cfg(feature = "redb-store")]
    Uncertain,
}

#[cfg(feature = "redb-store")]
pub(in crate::actor) mod commit;
#[cfg(feature = "redb-store")]
pub(in crate::actor) mod dispatch;
mod recovery;
mod schedule;
use schedule::{persist_and_schedule, schedule};
#[cfg(test)]
mod tests;
pub(crate) use recovery::recover;

/// Both timer and reconnect hold the same client lease across publication and deletion.
pub(super) async fn resolve_pending_will(
    shared: &Arc<BrokerShared>,
    client_id: &str,
    resumed: bool,
) -> StoreResult<()> {
    let pending = shared.pending_wills.entries.lock().get(client_id).map(|p| {
        (
            p.record.clone(),
            p.deadline,
            p.routed,
            p.saved,
            p.acl.clone(),
        )
    });
    if let Some((record, deadline, routed, saved, acl)) = pending {
        #[cfg(feature = "redb-store")]
        let saved = if matches!(saved, SaveState::Uncertain) {
            let saved = if commit::saved(shared, &record).await? {
                SaveState::Durable
            } else {
                SaveState::Volatile
            };
            if let Some(entry) = shared.pending_wills.entries.lock().get_mut(client_id) {
                entry.saved = saved;
            }
            saved
        } else {
            saved
        };
        if !routed && (!resumed || time::Instant::now() >= deadline) {
            #[cfg(feature = "redb-store")]
            if matches!(saved, SaveState::Durable) && shared.recovery_db().is_some() {
                commit::resolve(shared, &record, acl.as_ref()).await?;
                shared.pending_wills.entries.lock().remove(client_id);
                return Ok(());
            }
            let acl = acl.unwrap_or_else(|| shared.current_acl());
            route_will(shared, &record.identity, &acl, &record.message).await?;
            // A failed delete retries only the commit while this broker owns the record.
            if let Some(entry) = shared.pending_wills.entries.lock().get_mut(client_id) {
                entry.routed = true;
            }
        }
        #[cfg(feature = "redb-store")]
        if let Some(thread) = shared.recovery_db_thread() {
            if matches!(saved, SaveState::Durable) {
                // redb will-cancel on the dedicated store thread (mechanism a).
                thread.cancel_will(&record).await?;
            }
        } else {
            let client_id = client_id.to_string();
            shared
                .sessions_off_thread(move |s| s.delete_will(&client_id))
                .await?;
        }
        #[cfg(not(feature = "redb-store"))]
        {
            let _ = saved;
            let client_id = client_id.to_string();
            shared
                .sessions_off_thread(move |s| s.delete_will(&client_id))
                .await?;
        }
        shared.pending_wills.entries.lock().remove(client_id);
    }
    Ok(())
}

/// Publish the Will: route as the publisher on abnormal disconnect; MQTT 5 Will Delay defers publication (ADR-0004).
pub(crate) async fn publish_will(
    shared: &Arc<BrokerShared>,
    identity: &Identity,
    acl: &Arc<dyn Acl>,
    will: &Option<LastWill>,
    delay: u32,
) -> StoreResult<()> {
    let Some(will) = will else {
        return Ok(());
    };
    let publish = mqtt_proto::Message {
        topic: will.topic.clone(),
        qos: will.qos,
        retain: will.retain,
        payload: will.payload.clone(),
        properties: will
            .props
            .iter()
            .filter(|p| p.id() != PropertyId::WillDelayInterval)
            .cloned()
            .collect(),
    };
    if delay == 0 {
        return route_will(shared, identity, acl, &publish).await;
    }
    let duration = Duration::from_secs(u64::from(delay));
    let deadline = time::Instant::now() + duration;
    persist_and_schedule(
        shared,
        identity,
        publish,
        duration,
        deadline,
        super::ownership::allocate(shared).await,
        Arc::clone(acl),
    )
    .await
}

/// Read MQTT 5 Will Properties; other protocol versions publish immediately.
pub(super) fn will_delay_interval(props: &Properties, version: ProtocolVersion) -> u32 {
    if version != ProtocolVersion::V5 {
        return 0;
    }
    props
        .get(PropertyId::WillDelayInterval)
        .and_then(|p| match p {
            Property::WillDelayInterval(v) => Some(*v),
            _ => None,
        })
        .unwrap_or(0)
}

/// Route a Will as its publisher; a retained-quota refusal drops only the retention
/// (subscribers still receive the Will) while ACL denial drops the whole publication.
async fn route_will(
    shared: &Arc<BrokerShared>,
    identity: &Identity,
    acl: &Arc<dyn Acl>,
    publish: &mqtt_proto::Message,
) -> StoreResult<()> {
    let result = fanout_will(
        shared,
        &identity.client_id,
        identity,
        publish,
        &mut mqtt_router::RecipientBuffers::new(),
        acl,
    )
    .await;
    will_result(identity, result)
}

fn will_result(identity: &Identity, result: StoreResult<()>) -> StoreResult<()> {
    match result {
        Err(error @ BrokerError::AclDenied(_)) => {
            tracing::warn!(client_id = %identity.client_id, %error, "will publication rejected");
            Ok(())
        }
        result => result,
    }
}
