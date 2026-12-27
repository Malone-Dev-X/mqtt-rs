//! Injectable dependencies, storage observation, and initial session recovery.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;

use mqtt_router::Router;

use crate::auth::{Acl, Authenticator};
use crate::config::BrokerConfig;
use crate::error::{BrokerBuilderError, BrokerError};
use crate::registry::Registry;
use crate::store::{InMemoryMessageStore, InMemoryRetainedStore, InMemorySessionStore};
use crate::store::{MessageStore, RetainedStore, SessionStore};

use super::BrokerShared;

impl BrokerShared {
    /// Construct shared state. `build` defaults to in-memory storage and allow-all authentication; `Router` must be supplied explicitly.
    #[must_use]
    pub fn builder(config: BrokerConfig) -> BrokerSharedBuilder {
        BrokerSharedBuilder {
            config: Some(config),
            router: None,
            registry: None,
            sessions: None,
            messages: None,
            retained: None,
            auth: None,
            acl: None,
            listener_auth: HashMap::new(),
            sys_messages_recv: AtomicU64::new(0),
            sys_messages_sent: AtomicU64::new(0),
            sys_bytes_recv: AtomicU64::new(0),
            sys_bytes_sent: AtomicU64::new(0),
        }
    }
}

/// Builder for `BrokerShared` (dependencies are injectable; defaults are in-memory storage and allow-all authentication).
pub struct BrokerSharedBuilder {
    config: Option<BrokerConfig>,
    router: Option<Arc<Router>>,
    registry: Option<Arc<Registry>>,
    sessions: Option<Arc<dyn SessionStore>>,
    messages: Option<Arc<dyn MessageStore>>,
    retained: Option<Arc<dyn RetainedStore>>,
    auth: Option<Arc<dyn Authenticator>>,
    acl: Option<Arc<dyn Acl>>,
    listener_auth: HashMap<String, Arc<dyn Authenticator>>,
    sys_messages_recv: AtomicU64,
    sys_messages_sent: AtomicU64,
    sys_bytes_recv: AtomicU64,
    sys_bytes_sent: AtomicU64,
}

impl BrokerSharedBuilder {
    /// Supply the routing trie (required).
    #[must_use]
    pub fn router(mut self, router: Arc<Router>) -> Self {
        self.router = Some(router);
        self
    }

    /// Supply a connection registry (creates one by default).
    #[must_use]
    pub fn registry(mut self, registry: Arc<Registry>) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Supply session storage (in-memory by default).
    #[must_use]
    pub fn sessions(mut self, sessions: Arc<dyn SessionStore>) -> Self {
        self.sessions = Some(sessions);
        self
    }

    /// Supply message storage (in-memory by default).
    #[must_use]
    pub fn messages(mut self, messages: Arc<dyn MessageStore>) -> Self {
        self.messages = Some(messages);
        self
    }

    /// Supply retained-message storage (in-memory by default).
    #[must_use]
    pub fn retained(mut self, retained: Arc<dyn RetainedStore>) -> Self {
        self.retained = Some(retained);
        self
    }

    /// Supply an authenticator (allow-all by default; for development only).
    #[must_use]
    pub fn auth(mut self, auth: Arc<dyn Authenticator>) -> Self {
        self.auth = Some(auth);
        self
    }

    /// Supply an ACL (allow-all by default; for development only).
    #[must_use]
    pub fn acl(mut self, acl: Arc<dyn Acl>) -> Self {
        self.acl = Some(acl);
        self
    }

    /// Supply an explicit per-listener authenticator.
    ///
    /// The key must match an entry in [`BrokerConfig::listeners`]. An injected authenticator
    /// takes precedence over the listener's configured `auth_file` and the global authenticator,
    /// and remains active across configuration reloads.
    #[must_use]
    pub fn listener_auth(
        mut self,
        listener: impl Into<String>,
        auth: Arc<dyn Authenticator>,
    ) -> Self {
        self.listener_auth.insert(listener.into(), auth);
        self
    }

    /// Build the shared state (`Router` is required; other dependencies default to in-memory storage/allow-all).
    ///
    /// # Errors
    /// Returns `BrokerError::Builder` if no `Router` was supplied.
    pub fn build(self) -> Result<BrokerShared, BrokerError> {
        let router = self
            .router
            .ok_or(BrokerError::Builder(BrokerBuilderError::MissingRouter))?;
        let config = self
            .config
            .ok_or(BrokerError::Builder(BrokerBuilderError::MissingConfig))?;
        if let Some(unknown) = self
            .listener_auth
            .keys()
            .find(|listener| !config.listeners.contains(listener))
        {
            return Err(BrokerError::Builder(BrokerBuilderError::UnknownListener(
                unknown.clone(),
            )));
        }
        let injected_listeners: HashSet<String> = self.listener_auth.keys().cloned().collect();
        // Validate before any constructor can panic on a zero-sized channel,
        // semaphore or timer interval.
        config
            .validate_with_injected_listeners(&injected_listeners)
            .map_err(|error| BrokerError::Builder(BrokerBuilderError::Opaque(error.to_string())))?;
        let off_thread = crate::store_offthread::off_thread_for(&config);
        let sessions = Arc::new(crate::store::observed::Observed(
            self.sessions
                .unwrap_or_else(|| Arc::new(InMemorySessionStore::default())),
        ));
        let messages = Arc::new(crate::store::observed::Observed(
            self.messages
                .unwrap_or_else(|| Arc::new(InMemoryMessageStore::default())),
        ));
        let retained = Arc::new(crate::store::observed::Observed(
            self.retained
                .unwrap_or_else(|| Arc::new(InMemoryRetainedStore::default())),
        ));
        let off =
            crate::store_offthread::OffStores::new(off_thread, messages.clone(), retained.clone());
        let publish_rate = config.publish_rate_limit_global.unwrap_or(0) as u64;
        let (global_auth, global_acl) =
            super::security::load_global_security(&config, self.auth.as_ref(), self.acl.as_ref())?;
        let runtime =
            super::RuntimeSecurity::new(&config, &global_auth, &global_acl, &self.listener_auth)?;
        let shared = BrokerShared {
            shutdown: tokio::sync::watch::channel(false).0,
            connection_slots: Arc::new(tokio::sync::Semaphore::new(config.max_clients)),
            handshake_slots: Arc::new(tokio::sync::Semaphore::new(config.max_pending_connections)),
            pending_wills: Default::default(),
            #[cfg(feature = "redb-store")]
            recovery_store: None,
            config,
            router,
            registry: self.registry.unwrap_or_else(|| Arc::new(Registry::new())),
            sessions,
            messages,
            retained,
            off,
            #[cfg(feature = "redb-store")]
            store_thread: None,
            publish_rate_limiter: Mutex::new(crate::rate_limit::TokenBucket::new(publish_rate)),
            auth: global_auth,
            acl: global_acl,
            injected_global_auth: self.auth,
            injected_global_acl: self.acl,
            injected_listener_auth: self.listener_auth,
            listener_security: std::sync::RwLock::new(runtime),
            tls_slots: std::sync::RwLock::new(std::collections::HashMap::new()),
            sys_messages_recv: self.sys_messages_recv,
            sys_messages_sent: self.sys_messages_sent,
            sys_bytes_recv: self.sys_bytes_recv,
            sys_bytes_sent: self.sys_bytes_sent,
        };
        crate::actor::recover_sessions(&shared)?;
        Ok(shared)
    }
}
