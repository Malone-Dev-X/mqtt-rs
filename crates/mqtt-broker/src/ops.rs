//! Optional HTTP operations endpoint for health checks and Prometheus metrics.
//!
//! [`serve`] runs a small, bounded HTTP/1.1 server on a caller-supplied listener:
//! `GET/HEAD /metrics`, `GET/HEAD /healthz`, and `GET/HEAD /readyz`. It is intentionally
//! unauthenticated plaintext HTTP: bind it to loopback or a trusted network.

mod http;
mod prometheus;

use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use crate::broker_shared::BrokerShared;
use crate::metrics::SnapshotRecorder;

/// Maximum concurrent operations HTTP connections; excess connections are closed immediately.
const MAX_CONCURRENT_CONNECTIONS: usize = 64;
/// Per-connection read/write deadline covering slow or stalled requests.
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);

/// Serve operations HTTP requests until the listener fails or the task is aborted.
///
/// The caller installs a [`SnapshotRecorder`] globally to populate `/metrics` with recorded
/// `mqtt_*` series; an empty recorder handle still exposes health endpoints and `$SYS` samples.
///
/// # Errors
/// Return the listener accept error when the listening socket fails.
pub async fn serve(
    listener: TcpListener,
    shared: Arc<BrokerShared>,
    recorder: SnapshotRecorder,
) -> std::io::Result<()> {
    let slots = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNECTIONS));
    loop {
        let (mut stream, _) = listener.accept().await?;
        let Ok(permit) = Arc::clone(&slots).try_acquire_owned() else {
            continue;
        };
        let shared = Arc::clone(&shared);
        let recorder = recorder.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let _ = tokio::time::timeout(
                CONNECTION_TIMEOUT,
                http::handle_connection(&mut stream, &shared, &recorder),
            )
            .await;
        });
    }
}

#[cfg(test)]
mod tests;
