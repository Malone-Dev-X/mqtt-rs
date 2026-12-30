//! Persistent-session takeover, subscription recovery, and disconnect snapshots.

use mqtt_proto::ProtocolVersion;
use mqtt_proto::packet::{Connect, SubscribeOptions};
use mqtt_proto::properties::{Properties, Property, PropertyId};
use mqtt_router::SubscribeEntry;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};
use tracing::info;

use super::subscriptions::split_shared_filter;
use crate::auth::{AclDecision, Identity};
use crate::broker_shared::BrokerShared;
use crate::store::{StoreResult, StoredSession};

/// Resolve a session: active takeover, persistent-session recovery, and Session Expiry checks.
pub(super) async fn resolve_session(
    shared: &BrokerShared,
    client_id: &str,
    clean_start: bool,
    _version: ProtocolVersion,
    _connect: &Connect,
) -> StoreResult<bool> {
    // Admission has already waited for the previous connection's final snapshot.
    if clean_start {
        // `clean_start=true`: discard the previous session.
        super::ownership::destroy(shared, client_id).await?;
        return Ok(false);
    }
    // No clean start: load any previous session before applying expiry checks.
    let client_id = client_id.to_string();
    let load_id = client_id.clone();
    Ok(
        match shared
            .sessions_off_thread(move |s| s.load_session(&load_id))
            .await?
        {
            Some(stored) => {
                if stored.expiry_at.is_some_and(|e| Instant::now() >= e) {
                    super::ownership::destroy(shared, &client_id).await?;
                    return Ok(false);
                }
                // The expiry anchor was persisted on disconnect; restored routes reuse it.
                true
            }
            None => false,
        },
    )
}

/// Return the session expiry interval: MQTT 3 persistent sessions never expire; MQTT 5 uses SessionExpiryInterval (default 0 means expire on disconnect).
pub(super) fn session_expiry_interval(props: &Properties, version: ProtocolVersion) -> u32 {
    if version != ProtocolVersion::V5 {
        return u32::MAX;
    }
    props
        .get(PropertyId::SessionExpiryInterval)
        .and_then(|p| match p {
            Property::SessionExpiryInterval(v) => Some(*v),
            _ => None,
        })
        .unwrap_or(0)
}

/// Set the session expiry anchor: `MAX` means no expiration (`None`); otherwise use `now + interval`.
pub(super) fn expiry_anchor(interval: u32, now: Instant) -> Option<Instant> {
    if interval == u32::MAX {
        None
    } else {
        Some(now + Duration::from_secs(interval as u64))
    }
}

pub(super) fn restore_subscriptions(
    shared: &BrokerShared,
    identity: &Identity,
    present: bool,
    acl: &std::sync::Arc<dyn crate::auth::Acl>,
) -> StoreResult<()> {
    if !present {
        return Ok(());
    }
    let client_id = &identity.client_id;
    let Some(stored) = shared.sessions.load_session(client_id)? else {
        return Ok(());
    };
    reject_legacy_queue(&stored)?;
    let generation = stored.generation;
    shared.router.unsubscribe_all(client_id);
    for request in stored.subscriptions {
        let f = request.filter.as_str();
        if acl.allow_subscribe(identity, f) == AclDecision::Deny {
            continue;
        }
        // Shared subscriptions persist their original wire string (`$share/{group}/{filter}`), matching the trie `client_filters` representation.
        // Parse and register it again during recovery; invalid or ordinary filters retain the existing whole-string parsing behavior.
        if let Some((filter, group)) = split_shared_filter(f) {
            shared.router.subscribe_with_generation(
                SubscribeEntry {
                    client_id: client_id.clone(),
                    filter,
                    options: request.options,
                    shared_group: Some(group),
                },
                generation,
            );
        } else {
            shared.router.subscribe_with_generation(
                SubscribeEntry {
                    client_id: client_id.clone(),
                    filter: request.filter,
                    options: request.options,
                    shared_group: None,
                },
                generation,
            );
        }
    }
    Ok(())
}

/// Disconnect cleanup (session persistence and Session Expiry; crash-recovery snapshot).
pub(super) async fn cleanup(
    shared: &BrokerShared,
    client_id: &str,
    instance: &tokio::sync::mpsc::Sender<crate::registry::ConnCmd>,
    clean_start: bool,
    session_expiry: u32,
) -> StoreResult<()> {
    if !shared
        .registry
        .get(client_id)
        .is_some_and(|handle| handle.cmd_tx.same_channel(instance))
    {
        return Ok(());
    }
    if clean_start {
        // Clean start discards all old state before the new session can observe it.
        super::ownership::destroy(shared, client_id).await?;
    } else {
        // Offline entries already belong to MessageStore; only metadata changes here.
        let subs = shared.router.client_subscriptions(client_id);
        let load_id = client_id.to_string();
        let mut stored = shared
            .sessions_off_thread(move |s| s.load_session(&load_id))
            .await?
            .unwrap_or(StoredSession {
                client_id: client_id.to_owned(),
                generation: 0,
                principal: None,
                clean_start: false,
                subscriptions: Vec::new(),
                queued_outbound: Vec::new(),
                expiry_at: None,
            });
        stored.subscriptions = subs;
        stored.expiry_at = expiry_anchor(session_expiry, Instant::now());
        super::ownership::save(shared, &stored, false).await?;
        // Persistent sessions keep routes until the background sweep expires them.
    }
    info!(i18n_id = "cli-log-disconnected", client_id = %client_id, clean_start, "disconnected");
    Ok(())
}

pub(crate) fn recover_sessions(shared: &BrokerShared) -> StoreResult<()> {
    let acl = shared.current_acl();
    for stored in shared.sessions.list_sessions()? {
        if stored.expiry_at.is_some_and(|at| at <= Instant::now()) {
            continue;
        }
        reject_legacy_queue(&stored)?;
        let Some(principal) = stored.principal else {
            continue;
        };
        restore_subscriptions(
            shared,
            &Identity {
                principal,
                client_id: stored.client_id,
                groups: Vec::new(),
            },
            true,
            &acl,
        )?;
    }
    Ok(())
}

fn reject_legacy_queue(stored: &StoredSession) -> StoreResult<()> {
    if !stored.queued_outbound.is_empty() {
        return Err(crate::error::BrokerError::Store(
            crate::error::BrokerStoreError::LegacyQueue {
                client_id: stored.client_id.clone(),
            },
        ));
    }
    Ok(())
}

pub(super) async fn snapshot_subscriptions(
    shared: &BrokerShared,
    client_id: &str,
) -> StoreResult<()> {
    let client_id = client_id.to_string();
    let load_id = client_id.clone();
    if let Some(mut stored) = shared
        .sessions_off_thread(move |s| s.load_session(&load_id))
        .await?
    {
        let subscriptions = shared.router.client_subscriptions(&client_id);
        let current: HashMap<&str, SubscribeOptions> = subscriptions
            .iter()
            .map(|request| (request.filter.as_str(), request.options))
            .collect();
        let mut stored_filters = HashSet::with_capacity(stored.subscriptions.len());
        let unchanged = stored.subscriptions.len() == subscriptions.len()
            && current.len() == subscriptions.len()
            && stored.subscriptions.iter().all(|request| {
                let filter = request.filter.as_str();
                stored_filters.insert(filter) && current.get(filter) == Some(&request.options)
            });
        if unchanged {
            return Ok(());
        }
        stored.subscriptions = subscriptions;
        super::ownership::save(shared, &stored, false).await?;
    }
    Ok(())
}
