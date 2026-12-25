//! Process-global metrics recorder and its periodic log snapshot.

use mqtt_broker::metrics::SnapshotRecorder;

/// Install the metrics recorder as the process-global recorder when requested
/// and optionally spawn a task that logs a compact snapshot each interval.
///
/// Without a global recorder, every `mqtt_*` record in the broker is a no-op.
/// The returned handle is used by the HTTP operations endpoint. A global recorder
/// can only be installed once per process, so a second install is a no-op with a warning.
pub(crate) fn install_metrics_recorder(
    log_snapshots: bool,
    interval_secs: u64,
) -> Option<SnapshotRecorder> {
    let recorder = match SnapshotRecorder::new().install_global() {
        Ok(handle) => handle,
        Err(_) => {
            tracing::warn!("metrics recorder already installed; skipping snapshot logging");
            return None;
        }
    };
    if log_snapshots {
        let handle = recorder.clone();
        let interval = std::time::Duration::from_secs(interval_secs.max(1));
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                let snapshot = handle.snapshot();
                if snapshot.is_empty() {
                    continue;
                }
                let line = snapshot
                    .iter()
                    .map(|(name, m)| {
                        if m.histogram_records > 0 {
                            format!(
                                "{name}={{n:{},sum:{}}}",
                                m.histogram_records, m.histogram_sum
                            )
                        } else if m.counter > 0 {
                            format!("{name}={}", m.counter)
                        } else {
                            format!("{name}={}", m.gauge)
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(" ");
                tracing::info!(%line, "broker metrics snapshot");
            }
        });
    }
    Some(recorder)
}
