//! Shared broker configuration value types.

use std::path::PathBuf;

use serde::Deserialize;

/// Slow-consumer overflow policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OverflowPolicy {
    /// Drop the new message.
    DropNew,
    /// Drop the oldest message.
    DropOld,
    /// Disconnect (default).
    Disconnect,
}

/// Optional per-listener authentication and TLS override.
///
/// Values are paths/config switches scoped to one listener URI. Fields left as
/// `None` inherit the corresponding global broker field.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ListenerSecurityConfig {
    /// Require authentication for connections accepted by this listener.
    pub require_auth: Option<bool>,
    /// Credentials file for this listener; loading enables authentication for it.
    pub auth_file: Option<String>,
    /// Server certificate path for this listener.
    pub tls_cert: Option<String>,
    /// Server private key path for this listener.
    pub tls_key: Option<String>,
    /// Client CA path enabling mTLS for this listener.
    pub tls_client_ca: Option<String>,
}

/// Storage backend selection (default memory, optional crash-persistent redb).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StoreBackend {
    /// Default memory backend (no crash persistence).
    #[default]
    Memory,
    /// redb file (inflight replay after crashes, ADR-0012; requires `redb-store`).
    Redb(PathBuf),
}
