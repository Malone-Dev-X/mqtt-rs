//! Process-global metrics recorder and its periodic log snapshot.

/// Install the metrics recorder as the process-global recorder (when `enabled`)
/// and spawn a lightweight task that logs a compact snapshot each interval.
///
/// Without a global recorder, every `mqtt_*` record in the broker is a no-op;
/// this makes them observable in the logs. A global recorder can only be
/// installed once per process, so a second install is a no-op with a warning.
pub(crate) fn install_metrics_recorder(enabled: bool, interval_secs: u64) {
    if !enabled {
        return;
    }
    let recorder = match mqtt_broker::metrics::SnapshotRecorder::new().install_global() {
        Ok(handle) => handle,
        Err(_) => {
            tracing::warn!("metrics recorder already installed; skipping snapshot logging");
            return;
        }
    };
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
