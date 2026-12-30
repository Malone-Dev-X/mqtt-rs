//! Connection authentication and publish/subscribe access-control hooks.
//!
//! Broker depends on replaceable traits; default dev mode allows all (with a warning).

use bytes::Bytes;
use mqtt_proto::packet::Connect;

/// Authentication result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AuthResult {
    /// Allow.
    Allow,
    /// Reject (invalid credentials).
    Reject,
    /// Request another round of MQTT 5 enhanced authentication.
    Continue,
}

/// A decision and optional server data for initial MQTT 5 authentication or reauthentication.
#[derive(Clone)]
pub struct AuthReply {
    /// Authentication decision.
    pub result: AuthResult,
    /// Challenge data on `Continue`, final server data on `Allow`; at most 65535 bytes.
    /// Discarded on `Reject`; never included in this value's Debug output.
    pub data: Bytes,
}

impl std::fmt::Debug for AuthReply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthReply")
            .field("result", &self.result)
            .finish_non_exhaustive()
    }
}

/// Algorithm state owned by one initial MQTT 5 handshake, released on every exit.
pub trait EnhancedAuthSession: Send {
    /// Process CONNECT data, then each validated client AUTH response.
    /// Must return promptly without blocking I/O; absent data is an empty slice.
    fn step(&mut self, data: &[u8]) -> AuthReply;
}

/// Identity context produced by authentication for ACL use.
#[derive(Debug, Clone)]
pub struct Identity {
    /// Authenticated principal (username or certificate CN).
    pub principal: String,
    /// Client ID.
    pub client_id: String,
    /// User groups resolved from the authenticator at initial CONNECT.
    pub groups: Vec<String>,
}

/// Normalize identity groups from an authenticator: drop empty names, sort, and deduplicate.
pub(crate) fn normalize_groups(groups: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut groups: Vec<String> = groups
        .into_iter()
        .filter(|group| !group.is_empty())
        .collect();
    groups.sort();
    groups.dedup();
    groups
}

/// Authenticator trait.
pub trait Authenticator: Send + Sync + 'static {
    /// Resolve user groups for an authenticated identity before ACL, Will, or Session checks.
    ///
    /// Called once after successful initial authentication (ordinary or enhanced). Returning
    /// an empty list is the default; empty names are ignored and results are sorted/deduplicated.
    fn identity_groups(&self, _connect: &Connect, _principal: &str) -> Vec<String> {
        Vec::new()
    }

    /// Validate CONNECT; only `Allow` admits the connection, while `Continue` is rejected.
    fn authenticate(&self, connect: &Connect) -> AuthResult;

    /// Start initial MQTT 5 enhanced authentication when CONNECT includes a method.
    /// `None` keeps the existing `authenticate` path; `Some` replaces it for this handshake.
    fn begin_enhanced_auth(&self, _connect: &Connect) -> Option<Box<dyn EnhancedAuthSession>> {
        None
    }

    /// Validate a reauthentication step after protocol checks; the default rejects it.
    /// Implementations that previously returned `AuthResult` must now return `AuthReply`
    /// with challenge or final data, using `Bytes::new()` for an empty response.
    fn auth_challenge(&self, _identity: &Identity, _data: &[u8]) -> AuthReply {
        AuthReply {
            result: AuthResult::Reject,
            data: Bytes::new(),
        }
    }
}

/// Publish/subscribe decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AclDecision {
    /// The action is permitted.
    Allow,
    /// The action is denied.
    Deny,
}

/// ACL trait (separate publish/subscribe decisions; prefer deny by default).
pub trait Acl: Send + Sync + 'static {
    /// Whether publishing to this topic is allowed.
    fn allow_publish(&self, identity: &Identity, topic: &str) -> AclDecision;
    /// Whether publishing to this validated topic is allowed.
    ///
    /// Defaults to [`Acl::allow_publish`] using the topic string. Implementations can
    /// override this method to reuse the caller's validated [`mqtt_proto::TopicName`]
    /// without reparsing or allocating it.
    fn allow_publish_topic(
        &self,
        identity: &Identity,
        topic: &mqtt_proto::TopicName,
    ) -> AclDecision {
        self.allow_publish(identity, topic.as_str())
    }
    /// Whether subscribing to this filter is allowed.
    fn allow_subscribe(&self, identity: &Identity, filter: &str) -> AclDecision;
}

/// Development allow-all authenticator; replace with explicit authentication in production.
#[derive(Debug, Default)]
pub struct AllowAllAuth;

impl Authenticator for AllowAllAuth {
    fn authenticate(&self, connect: &Connect) -> AuthResult {
        // Record the principal (client_id may be recorded; never credentials).
        let _ = connect.client_id.clone();
        AuthResult::Allow
    }
}

/// Production deny-all ACL (prefer deny by default).
#[derive(Debug, Default)]
pub struct DenyAllAcl;

impl Acl for DenyAllAcl {
    fn allow_publish(&self, _identity: &Identity, _topic: &str) -> AclDecision {
        AclDecision::Deny
    }
    fn allow_subscribe(&self, _identity: &Identity, _filter: &str) -> AclDecision {
        AclDecision::Deny
    }
}

/// Allow-all ACL (dev mode only).
#[derive(Debug, Default)]
pub struct AllowAllAcl;

impl Acl for AllowAllAcl {
    fn allow_publish(&self, _identity: &Identity, _topic: &str) -> AclDecision {
        AclDecision::Allow
    }
    fn allow_subscribe(&self, _identity: &Identity, _filter: &str) -> AclDecision {
        AclDecision::Allow
    }
}
