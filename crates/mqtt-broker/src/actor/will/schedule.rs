use super::*;

pub(super) async fn persist_and_schedule(
    shared: &Arc<BrokerShared>,
    identity: &Identity,
    publish: mqtt_proto::Message,
    duration: Duration,
    deadline: time::Instant,
    allocation: StoreResult<u64>,
    acl: Arc<dyn Acl>,
) -> StoreResult<()> {
    let id = match allocation {
        Ok(id) => id,
        Err(error) => {
            // A volatile schedule is never used to query or consume a durable Will.
            schedule(
                shared,
                StoredWill {
                    id: 0,
                    identity: identity.clone(),
                    message: publish,
                    deadline: std::time::Instant::now() + duration,
                },
                deadline,
                SaveState::Volatile,
                Some(acl),
            );
            return Err(error);
        }
    };
    let record = StoredWill {
        id,
        identity: identity.clone(),
        message: publish,
        deadline: std::time::Instant::now() + duration,
    };
    let record_for_save = record.clone();
    let saved = shared
        .sessions_off_thread(move |s| s.save_will(&record_for_save))
        .await;
    // A failed commit must not suppress the live broker's timer.
    let state = if saved.is_ok() {
        SaveState::Durable
    } else {
        #[cfg(feature = "redb-store")]
        if shared.recovery_db().is_some() {
            SaveState::Uncertain
        } else {
            SaveState::Volatile
        }
        #[cfg(not(feature = "redb-store"))]
        {
            SaveState::Volatile
        }
    };
    schedule(shared, record, deadline, state, Some(acl));
    saved
}

pub(super) fn schedule(
    shared: &Arc<BrokerShared>,
    record: StoredWill,
    deadline: time::Instant,
    saved: SaveState,
    acl: Option<Arc<dyn Acl>>,
) {
    let client_id = record.identity.client_id.clone();
    let record = Arc::new(record);
    let token = Arc::downgrade(&record);
    let (cancel, mut cancelled) = oneshot::channel();
    shared.pending_wills.entries.lock().insert(
        client_id.clone(),
        PendingWill {
            record,
            routed: false,
            saved,
            deadline,
            acl,
            _cancel: cancel,
        },
    );
    let broker = Arc::downgrade(shared);
    tokio::spawn(async move {
        let mut wake = deadline;
        loop {
            tokio::select! {
                _ = &mut cancelled => return,
                _ = time::sleep_until(wake) => {}
            }
            let Some(shared) = broker.upgrade() else {
                return;
            };
            let _lease = shared.registry.admission(&client_id).await;
            if token.upgrade().is_none() {
                return;
            }
            match resolve_pending_will(&shared, &client_id, false).await {
                Ok(()) => return,
                Err(error) => tracing::error!(%client_id, %error, "delayed Will resolution failed"),
            }
            wake = time::Instant::now() + Duration::from_secs(5);
        }
    });
}
