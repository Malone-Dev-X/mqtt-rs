//! Atomic snapshots let the long-run driver distinguish warmup from measurement.

use std::{path::Path, sync::atomic::Ordering, time::Instant};

use super::Counters;
use crate::error::CliError;

pub(super) fn write(
    path: Option<&Path>,
    counters: &Counters,
    started: Instant,
) -> Result<(), CliError> {
    let Some(path) = path else { return Ok(()) };
    let snapshot = serde_json::json!({
        "elapsed_ms": started.elapsed().as_millis(),
        "published": counters.published.load(Ordering::Relaxed),
        "delivered": counters.delivered.load(Ordering::Relaxed),
        "dropped": counters.dropped.load(Ordering::Relaxed),
        "publishers_ready": counters.publishers_ready.load(Ordering::Relaxed),
        "subscribers_ready": counters.subscribers_ready.load(Ordering::Relaxed),
    });
    let temporary = path.with_extension("tmp");
    let io = |error: std::io::Error| {
        CliError::General(crate::i18n::detail("cli-io-error", &error.to_string()))
    };
    std::fs::write(&temporary, snapshot.to_string()).map_err(io)?;
    std::fs::rename(temporary, path).map_err(io)
}
