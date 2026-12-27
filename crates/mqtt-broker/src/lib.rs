//! mqtt-broker: connection actors, session registry, storage, authentication, and access control.
//!
//! The broker accepts MQTT 3.1/3.1.1/5.0 connections, drives one pure `mqtt_session::Session` per
//! connection, routes publications with `mqtt_router::Router`, and coordinates Will, retained,
//! shared-subscription, and offline delivery through pluggable storage traits. It runs on Tokio
//! and does not embed a CLI.
//!
//! # Entry points
//!
//! - Configuration: [`BrokerConfig`] validates listeners, limits, TLS material, operations, and
//!   OTLP settings; [`BrokerConfig::is_production_safe`] enforces authentication, ACL, and listener
//!   safety. Library listeners [`accept_loop`] and [`accept_loop_tls`] refuse unsafe configurations
//!   unless `allow_insecure_listener` is set for local development.
//! - Shared state: [`BrokerShared`] holds the registry, router, and store handles; construct it
//!   with [`default_shared`], [`shared_with_backend`], or [`BrokerShared::builder`] /
//!   [`BrokerSharedBuilder`]. [`system_topic_loop`] and [`expiry_sweep_loop`] provide background
//!   `$SYS/#` publishing and expiry cleanup.
//! - Connection runtime: [`accept_loop`], [`accept_loop_tls`], [`accept_loop_for_listener`],
//!   [`accept_loop_tls_for_listener`], [`run_connection`], and [`sweep_once`].
//! - Authentication and ACLs: [`Authenticator`], [`Acl`], [`AuthResult`], [`AuthReply`],
//!   [`AclDecision`], [`Identity`], [`AllowAllAuth`] and [`AllowAllAcl`] (development only),
//!   [`DenyAllAcl`], [`UserListAuth`], [`load_auth_file`], [`new_auth_entry`], and
//!   [`AUTH_HASH_ITERATIONS`].
//! - Storage and delivery: [`SessionStore`], [`MessageStore`], [`RetainedStore`], their in-memory
//!   implementations, [`StoreResult`], [`StoredOffline`], [`OfflineLimits`], [`RetainedLimits`],
//!   [`RoutedPublish`], [`QueuedPublish`], and [`Registry`].
//! - Observability and operations: [`SnapshotRecorder`], [`MetricSnapshot`], [`serve`],
//!   [`serve_with_options`], [`OpsOptions`], [`OpsTlsConfig`], [`load_auth_token_file`],
//!   [`PreparedOtlp`], [`OtlpRuntime`], [`OtlpLayer`], and [`capture_layer`].
//!
//! # Advanced modules
//!
//! The documented modules [`ops`], [`otlp`], [`store`], and `store_redb` remain public advanced
//! paths; every supported item is also re-exported from the crate root. The `store_redb` backend
//! and its root re-exports require the `redb-store` Cargo feature; without it,
//! [`StoreBackend::Redb`] is rejected at startup.
//!
//! # Errors and compatibility
//!
//! Runtime failures use [`BrokerError`] with typed [`BrokerProtocolError`],
//! [`BrokerTransportError`], [`BrokerStoreError`], and [`BrokerBuilderError`] causes. Public enums
//! are `#[non_exhaustive]`; downstream matches need wildcard arms.
//!
//! # Examples
//!
//! Validate configuration and construct in-memory shared state without binding a socket:
//!
//! ```
//! use mqtt_broker::{BrokerConfig, default_shared};
//!
//! let mut config = BrokerConfig::default();
//! config.allow_insecure_listener = true;
//! assert!(config.validate().is_ok());
//! assert!(!config.is_production_safe());
//! let shared = default_shared(config).unwrap();
//! assert!(!shared.is_shutting_down());
//! ```
//!
//! Serve TCP connections on the current Tokio runtime:
//!
//! ```no_run
//! use mqtt_broker::{BrokerConfig, accept_loop, default_shared};
//!
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! let mut config = BrokerConfig::default();
//! config.allow_insecure_listener = true;
//! let shared = default_shared(config)?;
//! let listener = tokio::net::TcpListener::bind("127.0.0.1:1883").await?;
//! accept_loop(listener, shared).await?;
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod acl_file;
mod actor;
mod auth;
mod auth_file;
mod auth_hash;
mod broker_shared;
mod config;
mod deliver;
mod error;
mod metrics;
pub mod ops;
pub mod otlp;
mod rate_limit;
mod registry;
pub mod store;
mod store_offthread;
/// redb persistence backend (ADR-0012; `redb-store` feature).
#[cfg(feature = "redb-store")]
pub mod store_redb;
/// Dedicated redb store thread (mechanism a; `redb-store` feature).
#[cfg(feature = "redb-store")]
mod store_thread;
mod sys_topic;

pub use actor::{
    RouterStrategy, SweepCounts, accept_loop, accept_loop_for_listener, accept_loop_tls,
    accept_loop_tls_for_listener, expiry_sweep_loop, run_connection, sweep_once,
};
pub use auth::{
    Acl, AclDecision, AllowAllAcl, AllowAllAuth, AuthReply, AuthResult, Authenticator, DenyAllAcl,
    EnhancedAuthSession, Identity,
};
pub use auth_file::{UserListAuth, load_auth_file};
pub use auth_hash::{AUTH_HASH_ITERATIONS, new_auth_entry};
pub use broker_shared::{BrokerShared, BrokerSharedBuilder, default_shared, shared_with_backend};
pub use config::{
    BrokerConfig, BrokerConfigError, ListenerSecurityConfig, OtlpConfig, OverflowPolicy,
    StoreBackend,
};
pub use deliver::RoutedPublish;
pub use error::{
    BrokerBuilderError, BrokerError, BrokerProtocolError, BrokerStoreError, BrokerTransportError,
};
pub use metrics::{MetricSnapshot, SnapshotRecorder};
pub use ops::{OpsOptions, OpsTlsConfig, load_auth_token_file, serve, serve_with_options};
pub use otlp::{OtlpLayer, OtlpRuntime, PreparedOtlp, capture_layer};
pub use registry::{ConnCmd, ConnectionHandle, QueuedPublish, Registry};
pub use store::{
    InMemoryMessageStore, InMemoryRetainedStore, InMemorySessionStore, MessageStore, OfflineLimits,
    RetainedLimits, RetainedMessage, RetainedStore, SessionStore, StoreResult, StoredOffline,
    StoredSession, StoredWill,
};
#[cfg(feature = "redb-store")]
pub use store_redb::{
    RedbMessageStore, RedbRetainedStore, RedbSessionStore, RedbStore, RedbStoreSet,
    open_redb_stores,
};
pub use sys_topic::system_topic_loop;
