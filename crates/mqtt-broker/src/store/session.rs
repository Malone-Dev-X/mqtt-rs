use std::collections::HashMap;
use std::sync::RwLock;
use std::time::Instant;

use mqtt_proto::packet::{Publish, SubRequest};

use super::{StoreResult, poisoned};

/// Persistent session metadata; a missing principal denotes an unowned legacy record.
#[derive(Debug, Clone)]
pub struct StoredSession {
    /// Client identifier owning the session.
    pub client_id: String,
    /// Stable incarnation; a new session must never inherit an old owner's records.
    pub generation: u64,
    /// Authenticated principal that owns the session, if known.
    pub principal: Option<String>,
    /// Whether the session was created with clean start.
    pub clean_start: bool,
    /// Stored subscription snapshot.
    pub subscriptions: Vec<SubRequest>,
    /// Legacy metadata only; nonempty queues require migration before recovery.
    pub queued_outbound: Vec<Publish>,
    /// Absolute session expiry deadline, if any.
    pub expiry_at: Option<Instant>,
}

impl StoredSession {
    /// Create session metadata with the given client ID and clean-start flag.
    #[must_use]
    pub fn new(client_id: impl Into<String>, clean_start: bool) -> Self {
        Self {
            client_id: client_id.into(),
            generation: 0,
            principal: None,
            clean_start,
            subscriptions: Vec::new(),
            queued_outbound: Vec::new(),
            expiry_at: None,
        }
    }

    /// Set the owning principal.
    #[must_use]
    pub fn principal(mut self, principal: impl Into<String>) -> Self {
        self.principal = Some(principal.into());
        self
    }

    /// Set the stored subscription snapshot.
    #[must_use]
    pub fn subscriptions(mut self, subscriptions: Vec<SubRequest>) -> Self {
        self.subscriptions = subscriptions;
        self
    }

    /// Set the absolute session expiry deadline.
    #[must_use]
    pub fn expiry_at(mut self, expiry_at: Option<Instant>) -> Self {
        self.expiry_at = expiry_at;
        self
    }
}

/// A scheduled publication survives session expiry and uses the original ACL identity.
#[derive(Clone)]
pub struct StoredWill {
    /// Durable Will identifier.
    pub id: u64,
    /// ACL identity captured at CONNECT.
    pub identity: crate::auth::Identity,
    /// Will publication.
    pub message: mqtt_proto::Message,
    /// Absolute Will publication deadline.
    pub deadline: Instant,
}

/// Fallible persistent session and Will-scheduling storage.
pub trait SessionStore: Send + Sync + 'static {
    /// Override all three Will operations for durable scheduling. Defaults are process-local.
    fn save_will(&self, _will: &StoredWill) -> StoreResult<()> {
        Ok(())
    }
    /// Delete the pending Will associated with a client ID.
    fn delete_will(&self, _client_id: &str) -> StoreResult<()> {
        Ok(())
    }
    /// List pending durable Wills in recovery order.
    fn list_wills(&self) -> StoreResult<Vec<StoredWill>> {
        Ok(Vec::new())
    }
    /// Insert or replace a session record.
    fn save_session(&self, session: &StoredSession) -> StoreResult<()>;
    /// Load a session by client identifier.
    fn load_session(&self, client_id: &str) -> StoreResult<Option<StoredSession>>;
    /// Delete a session by client identifier.
    fn delete_session(&self, client_id: &str) -> StoreResult<()>;
    /// List client IDs whose expiry deadline is at or before `now`.
    fn expired_sessions(&self, now: Instant) -> StoreResult<Vec<String>>;
    /// List all stored sessions.
    fn list_sessions(&self) -> StoreResult<Vec<StoredSession>>;
}

/// In-memory session and Will store.
#[derive(Debug, Default)]
pub struct InMemorySessionStore {
    sessions: RwLock<HashMap<String, StoredSession>>,
}

impl SessionStore for InMemorySessionStore {
    fn list_sessions(&self) -> StoreResult<Vec<StoredSession>> {
        Ok(self
            .sessions
            .read()
            .map_err(poisoned)?
            .values()
            .cloned()
            .collect())
    }

    fn save_session(&self, session: &StoredSession) -> StoreResult<()> {
        self.sessions
            .write()
            .map_err(poisoned)?
            .insert(session.client_id.clone(), session.clone());
        Ok(())
    }

    fn load_session(&self, client_id: &str) -> StoreResult<Option<StoredSession>> {
        Ok(self
            .sessions
            .read()
            .map_err(poisoned)?
            .get(client_id)
            .cloned())
    }

    fn delete_session(&self, client_id: &str) -> StoreResult<()> {
        self.sessions.write().map_err(poisoned)?.remove(client_id);
        Ok(())
    }

    fn expired_sessions(&self, now: Instant) -> StoreResult<Vec<String>> {
        Ok(self
            .sessions
            .read()
            .map_err(poisoned)?
            .iter()
            .filter(|(_, s)| s.expiry_at.is_some_and(|t| t <= now))
            .map(|(key, _)| key.clone())
            .collect())
    }
}
