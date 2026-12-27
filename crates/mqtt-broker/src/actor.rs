//! Per-connection orchestration, routing, and persistent-session lifecycle.

mod actions;
mod admission;
mod authentication;
mod connection;
mod connection_loop;
mod expiry;
mod handshake;
mod initial_auth;
mod lifecycle;
mod listeners;
pub(crate) mod offline;
pub(crate) mod ownership;
mod persistence;
mod retained;
mod routing;
mod subscriptions;
pub(crate) mod will;

pub use connection::run_connection;
pub use expiry::{SweepCounts, expiry_sweep_loop, sweep_once};
pub(crate) use lifecycle::recover_sessions;
pub use listeners::{
    accept_loop, accept_loop_for_listener, accept_loop_tls, accept_loop_tls_for_listener,
};
pub use mqtt_router::SharedStrategy as RouterStrategy;

#[cfg(test)]
mod tests;
