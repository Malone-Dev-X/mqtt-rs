//! mqtt-broker: connection Actors, session registry, storage, authentication, and access control.
//!
//! Responsibilities: accept loop, connection Actors, session registry (DashMap), storage orchestration,
//! authentication/ACL hooks, Will/retained/shared-subscription delivery, and graceful shutdown.
//!
//! Main APIs (`BrokerShared` built via [`broker_shared`]; `actor` supplies accept/connection loops):
//! - **Configuration**: [`BrokerConfig`] (listeners — defaulting to the loopback
//!   `mqtt://127.0.0.1:1883` —, `max_packet_size`/`max_clients`/`max_subscriptions`,
//!   [`OverflowPolicy`], `store_backend` [`StoreBackend`], etc.) and the production-safety guard
//!   [`BrokerConfig::is_production_safe`]; the library listener entry points
//!   ([`actor::accept_loop`] / [`actor::accept_loop_tls`]) refuse a configuration that is not
//!   production-safe unless [`BrokerConfig::allow_insecure_listener`] is set for local development.
//! - **Shared state**: [`BrokerShared`] (session registry, `mqtt_router::Router`, storage traits, counters),
//!   [`default_shared`] / [`shared_with_backend`] / [`BrokerSharedBuilder`];
//! - **Connection loops**: [`actor::accept_loop`] (TCP) / [`actor::accept_loop_tls`] (TLS/WS),
//!   [`actor::run_connection`] (one connection Actor), [`actor::sweep_once`] / [`actor::expiry_sweep_loop`]
//!   (background expiry cleanup for sessions/offline/retained messages);
//! - **Authentication/ACL**: [`Authenticator`] / [`Acl`] ([`AllowAllAuth`] dev only, [`DenyAllAcl`] production,
//!   [`UserListAuth`] exact credential matching via [`auth_file`]);
//! - **Storage traits**: [`SessionStore`] / [`MessageStore`] / [`RetainedStore`] (default in-memory;
//!   `store_redb` provides redb persistence with `redb-store`);
//! - **System topics**: [`sys_topic`] (`$SYS/#` connection/message counts); **metrics**: [`metrics`];
//!   **operations HTTP**: [`ops`] (`/metrics`, `/healthz`, `/readyz`).
//!
//! Actors orchestrate protocol semantics (session takeover, Will, retained/shared messages, Topic Alias, etc.)
//! via [`mqtt_session`] and [`mqtt_router`], without reimplementing protocol rules.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod acl_file;
pub mod actor;
pub mod auth;
pub mod auth_file;
pub mod auth_hash;
pub mod broker_shared;
pub mod config;
pub mod deliver;
pub mod error;
pub mod metrics;
pub mod ops;
pub mod otlp;
mod rate_limit;
pub mod registry;
pub mod store;
mod store_offthread;
/// redb persistence backend (ADR-0012; `redb-store` feature).
#[cfg(feature = "redb-store")]
pub mod store_redb;
/// Dedicated redb store thread (mechanism a; `redb-store` feature).
#[cfg(feature = "redb-store")]
mod store_thread;
pub mod sys_topic;

pub use actor::{
    RouterStrategy, SweepCounts, accept_loop, accept_loop_for_listener, accept_loop_tls,
    accept_loop_tls_for_listener, expiry_sweep_loop, run_connection, sweep_once,
};
pub use auth::{
    Acl, AclDecision, AllowAllAcl, AllowAllAuth, AuthReply, AuthResult, Authenticator, DenyAllAcl,
    EnhancedAuthSession, Identity,
};
pub use auth_file::{UserListAuth, load_auth_file};
pub use broker_shared::{BrokerShared, BrokerSharedBuilder, default_shared, shared_with_backend};
pub use config::{
    BrokerConfig, BrokerConfigError, ListenerSecurityConfig, OtlpConfig, OverflowPolicy,
    StoreBackend,
};
pub use error::{
    BrokerBuilderError, BrokerError, BrokerProtocolError, BrokerStoreError, BrokerTransportError,
};
pub use registry::{ConnCmd, ConnectionHandle, Registry};
pub use store::{
    InMemoryMessageStore, InMemoryRetainedStore, InMemorySessionStore, MessageStore,
    RetainedMessage, RetainedStore, SessionStore, StoredSession, StoredWill,
};
#[cfg(feature = "redb-store")]
pub use store_redb::{RedbStoreSet, open_redb_stores};
