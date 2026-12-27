use super::{BrokerShared, StoreResult, schedule};
use crate::actor::{offline, routing};
use std::sync::Arc;
use std::time::Instant;

/// All listeners share one recovery barrier after subscriptions have been restored.
pub(crate) async fn recover(shared: &Arc<BrokerShared>) -> StoreResult<()> {
    #[cfg(feature = "redb-store")]
    super::dispatch::start(shared).await?;
    shared
        .pending_wills
        .recovered
        .get_or_try_init(|| async { restore(shared).await })
        .await
        .map(|_| ())
}

async fn restore(shared: &Arc<BrokerShared>) -> StoreResult<()> {
    let pending = &shared.pending_wills.recovery_delete;
    // A listener may retry initialization after another listener's delete failed.
    let retry = pending.lock().clone();
    if let Some(id) = retry {
        shared
            .sessions_off_thread(move |s| s.delete_will(&id))
            .await?;
        *pending.lock() = None;
    }
    let mut records = shared.sessions_off_thread(|s| s.list_wills()).await?;
    records.sort_by_key(|record| record.deadline);
    for record in records {
        let remaining = record.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            #[cfg(feature = "redb-store")]
            if shared.recovery_db().is_some() {
                // redb will-commit resolution on the dedicated store thread (mechanism a).
                super::commit::resolve(shared, &record, None).await?;
                continue;
            }
            match routing::recovered_deliveries(shared, &record).await {
                Ok(deliveries) => {
                    offline::enqueue_recovered(shared, &record, &deliveries).await?;
                }
                Err(error) => super::will_result(&record.identity, Err(error))?,
            }
            let client_id = record.identity.client_id;
            let to_delete = client_id.clone();
            shared
                .sessions_off_thread(move |s| s.delete_will(&to_delete))
                .await
                .inspect_err(move |_| *pending.lock() = Some(client_id))?;
        } else {
            schedule(
                shared,
                record,
                tokio::time::Instant::now() + remaining,
                super::SaveState::Durable,
                None,
            );
        }
    }
    Ok(())
}
