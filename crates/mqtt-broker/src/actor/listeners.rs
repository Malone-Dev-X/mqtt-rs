//! Listener-owned connections with shared admission budgets and a shutdown barrier.

use std::{sync::Arc, time::Duration};
use tokio::{net::TcpListener, task::JoinSet};
use tracing::debug;

use super::connection::run_pending;
use crate::auth::{Acl, Authenticator};
use crate::{broker_shared::BrokerShared, error::BrokerError};

/// Library-level production-safety guard: refuse to accept connections for a configuration that is
/// not [`crate::config::BrokerConfig::is_production_safe`] unless the caller explicitly opted out with
/// [`crate::config::BrokerConfig::allow_insecure_listener`]. Runs before any startup side effect
/// (Will recovery) or accept.
fn check_listener_safety(shared: &BrokerShared) -> Result<(), BrokerError> {
    let config = &shared.config;
    if !config.is_production_safe() && !config.allow_insecure_listener {
        return Err(BrokerError::UnsafeListener);
    }
    Ok(())
}

/// Accept TCP connections with shared handshake/admission budgets until shutdown;
/// enforces the library production-safety guard before any accept side effect.
pub async fn accept_loop(
    listener: TcpListener,
    shared: Arc<BrokerShared>,
) -> Result<(), BrokerError> {
    accept_loop_with_security(listener, shared, None).await
}

/// Accept TCP connections using the policy configured for a specific listener URI.
pub async fn accept_loop_for_listener(
    listener: TcpListener,
    shared: Arc<BrokerShared>,
    listener_uri: impl Into<String>,
) -> Result<(), BrokerError> {
    let listener_uri = listener_uri.into();
    accept_loop_with_security(listener, shared, Some(listener_uri)).await
}

async fn accept_loop_with_security(
    listener: TcpListener,
    shared: Arc<BrokerShared>,
    listener_uri: Option<String>,
) -> Result<(), BrokerError> {
    check_listener_safety(&shared)?;
    super::will::recover(&shared).await?;
    let mut tasks = JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            _ = shared.stopping() => break Ok(()),
            _ = tasks.join_next(), if !tasks.is_empty() => {},
            // Acquire the handshake permit before accepting: an accepted socket has no
            // cancellation point afterwards, so cancelling this select branch on shutdown
            // or task completion cannot silently drop a connection.
            accepted = async {
                let permit = shared.handshake_slots.clone().acquire_owned().await
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
                let (stream, peer) = listener.accept().await?;
                Ok::<_, std::io::Error>((stream, peer, permit))
            } => match accepted {
                Ok((stream, peer, permit)) => {
                    let shared = shared.clone();
                    let listener_uri = listener_uri.clone();
                    tasks.spawn(async move {
                        let (auth, acl) = shared.listener_security(listener_uri.as_deref());
                        connection(Box::new(stream), peer.to_string(), shared, permit, auth, acl).await;
                    });
                }
                Err(source) => break Err(BrokerError::Listen {
                    addr: listener.local_addr().map(|a| a.to_string()).unwrap_or_default(), source,
                }),
            }
        }
    };
    finish(&shared, &mut tasks).await?;
    result
}

/// Accept TCP before starting TLS/WS negotiation; one stalled peer owns only its own task.
pub async fn accept_loop_tls(
    listener: mqtt_transport::Listener,
    shared: Arc<BrokerShared>,
) -> Result<(), BrokerError> {
    accept_loop_tls_with_security(listener, shared, None).await
}

/// Accept TLS/WebSocket connections using the policy configured for a specific listener URI.
pub async fn accept_loop_tls_for_listener(
    listener: mqtt_transport::Listener,
    shared: Arc<BrokerShared>,
    listener_uri: impl Into<String>,
) -> Result<(), BrokerError> {
    let listener_uri = listener_uri.into();
    accept_loop_tls_with_security(listener, shared, Some(listener_uri)).await
}

async fn accept_loop_tls_with_security(
    listener: mqtt_transport::Listener,
    shared: Arc<BrokerShared>,
    listener_uri: Option<String>,
) -> Result<(), BrokerError> {
    check_listener_safety(&shared)?;
    super::will::recover(&shared).await?;
    let mut tasks = JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            _ = shared.stopping() => break Ok(()),
            _ = tasks.join_next(), if !tasks.is_empty() => {},
            // Same ordering as `accept_loop`: hold the handshake permit before accepting so
            // branch cancellation cannot drop an already-accepted connection.
            accepted = async {
                let handshake = shared.handshake_slots.clone().acquire_owned().await.map_err(|e| std::io::Error::other(e.to_string()))?;
                let pending = listener.accept_pending().await.map_err(|e| std::io::Error::other(e.to_string()))?;
                Ok::<_, std::io::Error>((pending, handshake))
            } => match accepted {
                Ok((pending, handshake)) => {
                    let shared = shared.clone();
                    let listener_uri = listener_uri.clone();
                    tasks.spawn(async move {
                        let negotiated = tokio::select! {
                            biased;
                            _ = shared.stopping() => return,
                            result = tokio::time::timeout(shared.config.connect_timeout, pending.handshake()) => result,
                        };
                        match negotiated {
                            Ok(Ok((stream, peer))) => {
                                let (auth, acl) = shared.listener_security(listener_uri.as_deref());
                                connection(stream, peer.to_string(), shared, handshake, auth, acl).await;
                            }
                            _ => debug!(i18n_id = "cli-log-handshake-skipped", "transport handshake failed or timed out"),
                        }
                    });
                }
                Err(source) => break Err(BrokerError::Listen {
                    addr: listener.local_addr().map(|a| a.to_string()).unwrap_or_default(), source,
                }),
            }
        }
    };
    finish(&shared, &mut tasks).await?;
    result
}

async fn connection(
    stream: Box<dyn mqtt_transport::Stream>,
    peer: String,
    shared: Arc<BrokerShared>,
    pending: tokio::sync::OwnedSemaphorePermit,
    auth: Arc<dyn Authenticator>,
    acl: Arc<dyn Acl>,
) {
    if let Err(error) = run_pending(stream, peer, shared, Some(pending), auth, acl).await {
        debug!(i18n_id = "cli-log-connection-ended", %error, "connection ended");
    }
}

async fn finish(shared: &BrokerShared, tasks: &mut JoinSet<()>) -> Result<(), BrokerError> {
    shared.request_shutdown();
    let drained = tokio::time::timeout(Duration::from_secs(1), async {
        while tasks.join_next().await.is_some() {}
    })
    .await;
    if drained.is_err() {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
        return Err(BrokerError::Protocol(
            crate::error::BrokerProtocolError::ConnectionShutdownDeadlineExceeded,
        ));
    }
    Ok(())
}
