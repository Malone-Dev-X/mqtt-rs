//! Session incarnation operations shared by setup, snapshots, and expiry.

use crate::broker_shared::BrokerShared;
use crate::store::{StoreResult, StoredSession};

pub(super) async fn bind(
    shared: &BrokerShared,
    identity: &crate::Identity,
    resumed: bool,
    persistent: bool,
) -> StoreResult<u64> {
    let mut stored = if resumed {
        let client_id = identity.client_id.clone();
        shared
            .sessions_off_thread(move |s| s.load_session(&client_id))
            .await?
            .ok_or_else(|| crate::error::BrokerError::Store("resumed session missing".into()))?
    } else {
        let mut session = StoredSession::new(&identity.client_id, false);
        session.generation = allocate(shared).await?;
        session
    };
    // A resumed session remains active until disconnect even when the new expiry is zero.
    if persistent || resumed {
        stored = stored.principal(&identity.principal).expiry_at(None);
        save(shared, &stored, !resumed).await?;
    }
    Ok(stored.generation)
}

pub(super) async fn allocate(shared: &BrokerShared) -> StoreResult<u64> {
    #[cfg(feature = "redb-store")]
    if let Some(thread) = shared.recovery_db_thread() {
        return thread.allocate_generation().await;
    }
    let _ = shared;
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
        .map_err(|_| crate::error::BrokerError::Store("session generation exhausted".into()))
}

pub(super) async fn save(
    shared: &BrokerShared,
    session: &StoredSession,
    create: bool,
) -> StoreResult<()> {
    #[cfg(feature = "redb-store")]
    if let Some(thread) = shared.recovery_db_thread() {
        // Generation-aware redb ownership write on the dedicated store thread (mechanism a).
        if !thread.save_owned_session(session, create).await? {
            return Err(crate::error::BrokerError::Store(
                "session ownership changed".into(),
            ));
        }
        return Ok(());
    }
    let _ = create;
    let session = session.clone();
    shared
        .sessions_off_thread(move |s| s.save_session(&session))
        .await
}

pub(super) async fn destroy(shared: &BrokerShared, client_id: &str) -> StoreResult<()> {
    let client_id = client_id.to_string();
    let load_id = client_id.clone();
    let stored = shared
        .sessions_off_thread(move |s| s.load_session(&load_id))
        .await?;
    #[cfg(feature = "redb-store")]
    if let Some(thread) = shared.recovery_db_thread() {
        if let Some(stored) = stored {
            // Generation-aware redb ownership write on the dedicated store thread (mechanism a).
            thread
                .destroy_session(&client_id, stored.generation)
                .await?;
            shared
                .router
                .unsubscribe_generation(&client_id, stored.generation);
        } else {
            // A nonpersistent connection has routes but no stored session; its
            // exchanges still live in the shared message store and must not
            // survive into a later persistent session with the same client ID.
            super::persistence::clear_exchanges(shared, &client_id).await?;
            super::offline::drop_offline_client(shared, &client_id).await?;
            shared.router.unsubscribe_all(&client_id);
        }
        return Ok(());
    }
    let _ = stored;
    let delete_id = client_id.clone();
    shared
        .sessions_off_thread(move |s| s.delete_session(&delete_id))
        .await?;
    super::persistence::clear_exchanges(shared, &client_id).await?;
    super::offline::drop_offline_client(shared, &client_id).await?;
    shared.router.unsubscribe_all(&client_id);
    Ok(())
}
