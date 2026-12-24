//! Configuration-based defaults and storage-backend selection.

use std::sync::Arc;

use mqtt_router::{Router, SharedStrategy};

use super::{BrokerShared, BrokerSharedBuilder};
use crate::auth::{Acl, Authenticator};
use crate::config::{BrokerConfig, StoreBackend};
use crate::error::BrokerError;
use crate::store::{InMemoryMessageStore, InMemoryRetainedStore, InMemorySessionStore};
use crate::store::{MessageStore, RetainedLimits, RetainedStore, SessionStore};

/// Create shared state with in-memory storage and the configured Auth/ACL profiles.
/// Unset profiles allow all operations and are intended for development only.
///
/// # Errors
/// Returns configuration errors when an Auth/ACL file cannot be loaded.
pub fn default_shared(config: BrokerConfig) -> Result<Arc<BrokerShared>, BrokerError> {
    Ok(Arc::new(configured_builder(config)?.build()?))
}

fn configured_builder(config: BrokerConfig) -> Result<BrokerSharedBuilder, BrokerError> {
    let auth = auth_profile_from_config(&config)?;
    let acl = acl_profile_from_config(&config)?;
    let retained_limits = RetainedLimits {
        max_entries: config.retained_max_entries,
        max_bytes: config.retained_max_bytes,
    };
    let mut builder = BrokerShared::builder(config)
        .router(Arc::new(Router::new(SharedStrategy::RoundRobin)))
        .retained(Arc::new(InMemoryRetainedStore::with_limits(
            retained_limits,
        )));
    if let Some(auth) = auth {
        builder = builder.auth(auth);
    }
    if let Some(acl) = acl {
        builder = builder.acl(acl);
    }
    Ok(builder)
}

fn auth_profile_from_config(
    config: &BrokerConfig,
) -> Result<Option<Arc<dyn Authenticator>>, BrokerError> {
    match &config.auth_file {
        Some(path) => Ok(Some(crate::auth_file::load_auth_file(
            std::path::Path::new(path),
        )?)),
        None => Ok(None),
    }
}

fn acl_profile_from_config(config: &BrokerConfig) -> Result<Option<Arc<dyn Acl>>, BrokerError> {
    match &config.acl_file {
        Some(path) => Ok(Some(Arc::new(crate::acl_file::load_acl_file(
            std::path::Path::new(path),
        )?))),
        None => Ok(None),
    }
}

/// Construct shared state using `config.store_backend` (ADR-0012).
/// `Memory` uses in-memory storage (the default); `Redb(path)` uses redb persistence (feature `redb-store`).
/// Configuring `Redb` without the required feature is a startup error.
pub fn shared_with_backend(config: BrokerConfig) -> Result<Arc<BrokerShared>, BrokerError> {
    let retained_limits = RetainedLimits {
        max_entries: config.retained_max_entries,
        max_bytes: config.retained_max_bytes,
    };
    #[cfg(feature = "redb-store")]
    let mut recovery_store = None;
    #[cfg(feature = "redb-store")]
    let mut store_thread = None;
    let (sessions, messages, retained): (
        Arc<dyn SessionStore>,
        Arc<dyn MessageStore>,
        Arc<dyn RetainedStore>,
    ) = match &config.store_backend {
        StoreBackend::Memory => (
            Arc::new(InMemorySessionStore::default()),
            Arc::new(InMemoryMessageStore::default()),
            Arc::new(InMemoryRetainedStore::with_limits(retained_limits)),
        ),
        StoreBackend::Redb(_path) => {
            #[cfg(feature = "redb-store")]
            {
                let store = crate::store_redb::RedbStore::open(_path)?;
                let handles = store.stores_with_retained_limits(retained_limits);
                // Mechanism a: the dedicated thread owns the generation-aware/Will/notification
                // subsystem; the trait stores stay on the bounded off-thread path.
                store_thread = Some(crate::store_thread::StoreThread::start(store.clone())?);
                recovery_store = Some(store);
                handles
            }
            #[cfg(not(feature = "redb-store"))]
            {
                return Err(BrokerError::Store(
                    crate::error::BrokerStoreError::BackendUnavailable,
                ));
            }
        }
    };
    let builder = configured_builder(config)?
        .sessions(sessions)
        .messages(messages)
        .retained(retained);
    let shared = builder.build()?;
    #[cfg(feature = "redb-store")]
    let shared = BrokerShared {
        recovery_store: recovery_store.map(|db| super::RecoveryStore {
            db,
            handles: (
                shared.sessions.clone(),
                shared.messages.clone(),
                shared.retained.clone(),
            ),
        }),
        store_thread,
        ..shared
    };
    Ok(Arc::new(shared))
}
