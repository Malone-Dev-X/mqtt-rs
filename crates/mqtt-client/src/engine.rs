//! Client handle and protocol driver, separated by connection responsibility.
//!
//! The handle stages bounded commands; the handshake negotiates a Session;
//! the connection loop executes Session actions. Reconnect retains publication
//! state and uses an independent backoff policy.

mod actions;
mod authentication;
mod backoff;
mod command;
mod connection;
mod handle;
mod handshake;
mod reconnect;
mod subscriptions;

pub use handle::Client;

#[cfg(test)]
mod tests;
