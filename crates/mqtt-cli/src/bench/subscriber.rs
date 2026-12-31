use std::time::{Instant, SystemTime};

use std::sync::Arc;

use mqtt_client::{Client, ClientEvent};

use super::{CliError, Counters, Duration, JoinSet, QoS};
use crate::conn::ClientConnection;
use crate::sub::{SubscriptionFuture, SubscriptionStep, subscribe_all, subscription_step};

pub(super) async fn wait_ready(
    tasks: &mut JoinSet<Result<(), CliError>>,
    counters: &Counters,
    expected: usize,
) -> Result<(), CliError> {
    // Notifications can coalesce. The ready count remains authoritative.
    while counters
        .subscribers_ready
        .load(std::sync::atomic::Ordering::Acquire)
        < expected as u64
    {
        tokio::select! {
            result = tasks.join_next() => {
                if let Some(result) = result { check_subscriber(result)?; }
                return Err(CliError::Connect(crate::i18n::t("cli-subscribe-error")));
            }
            _ = counters.subscription_changed.notified() => {}
        }
    }
    Ok(())
}

/// The last publisher starts the shared drain window.
pub(super) async fn drain_subscribers(
    tasks: &mut JoinSet<Result<(), CliError>>,
) -> Result<(), CliError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while let Ok(Some(result)) = tokio::time::timeout_at(deadline, tasks.join_next()).await {
        check_subscriber(result)?;
    }
    tasks.shutdown().await;
    Ok(())
}

pub(super) fn check_subscriber(
    result: Result<Result<(), CliError>, tokio::task::JoinError>,
) -> Result<(), CliError> {
    result.map_err(|e| {
        CliError::General(crate::i18n::detail("cli-subscriber-join", &e.to_string()))
    })?
}

/// Count messages until the worker finishes draining or the connection ends.
///
/// Diagnostics: when `report_stalls` is set (long-run driver only), a receive
/// gap >= 20 ms (200x the 100 us inter-arrival at 10000 msg/s) is logged to
/// stderr with the monotonic age and realtime/monotonic divergence so a stall
/// can be attributed to this drain loop versus the broker delivery path.
/// Correctness gates (`bench_gate`) keep stderr empty, so diagnostics are off
/// unless the caller asks for them.
pub(super) async fn bench_subscriber(
    connection: Arc<ClientConnection>,
    client_id: String,
    qos: QoS,
    counters: std::sync::Arc<Counters>,
    filter: String,
    report_stalls: bool,
) -> Result<(), CliError> {
    let cfg = connection.client_config(client_id.clone());
    let (client, mut events) = Client::connect(cfg).await?;
    crate::conn::wait_connected(&mut events, 10).await?;
    let filters = [filter];
    let mut subscription: Option<SubscriptionFuture<'_>> =
        Some(Box::pin(subscribe_all(&client, &filters, qos)));
    // Discard pre-ready deliveries (including retained messages) while draining
    // events so subscription setup cannot block on a full event queue.
    loop {
        match subscription_step(&mut subscription, &mut events).await {
            SubscriptionStep::Subscribed(result) => {
                subscription = None;
                result?;
                break;
            }
            SubscriptionStep::Event(Some(_)) => {}
            SubscriptionStep::Event(None) => {
                return Err(CliError::Connect(crate::i18n::t("cli-channel-closed")));
            }
        }
    }
    // subscribe returns only after a successful matching SUBACK.
    counters
        .subscribers_ready
        .fetch_add(1, std::sync::atomic::Ordering::Release);
    counters.subscription_changed.notify_one();
    let start_mono = Instant::now();
    let start_real = SystemTime::now();
    let mut last = Instant::now();
    loop {
        let message = match subscription_step(&mut subscription, &mut events).await {
            SubscriptionStep::Subscribed(result) => {
                subscription = None;
                result?;
                continue;
            }
            SubscriptionStep::Event(Some(ClientEvent::Message(message))) => message,
            SubscriptionStep::Event(Some(ClientEvent::Connected)) => {
                // Clean sessions lose all filters on disconnect; resubscribe while
                // continuing to drain in-flight workload events.
                subscription = Some(Box::pin(subscribe_all(&client, &filters, qos)));
                continue;
            }
            SubscriptionStep::Event(Some(_)) => continue,
            SubscriptionStep::Event(None) => {
                return Err(CliError::Connect(crate::i18n::t("cli-channel-closed")));
            }
        };
        let now = Instant::now();
        let gap = now - last;
        last = now;
        if report_stalls && gap.as_millis() >= 20 {
            eprintln!(
                "SUB-STALL client_id={} t_ms={} gap_ms={} real_div_ms={}",
                client_id,
                (now - start_mono).as_millis(),
                gap.as_millis(),
                real_divergence_ms(start_real, now - start_mono),
            );
        }
        if counters.e2e.load(std::sync::atomic::Ordering::Relaxed) && message.payload.len() >= 8 {
            let mut stamp = [0u8; 8];
            stamp.copy_from_slice(&message.payload[..8]);
            let sent_nanos = u64::from_be_bytes(stamp);
            let received_nanos = SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos() as u64;
            let latency_ms = received_nanos.saturating_sub(sent_nanos) as f64 / 1_000_000.0;
            if let Ok(mut samples) = counters.e2e_latencies.lock() {
                samples.push(latency_ms);
            }
        }
        counters
            .delivered
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Realtime minus monotonic since `start_real`, in ms; a step means the
/// host/VM wall clock moved (NTP/WSL clock resync) relative to monotonic.
/// Negative when the wall clock lags monotonic (the drift this diagnostic exists to report).
pub(super) fn real_divergence_ms(start_real: SystemTime, monotonic_elapsed: Duration) -> f64 {
    match SystemTime::now().duration_since(start_real) {
        Ok(real_elapsed) => match real_elapsed.checked_sub(monotonic_elapsed) {
            Some(ahead) => ahead.as_secs_f64() * 1000.0,
            // Duration cannot be negative; express the lag without panicking.
            None => -(monotonic_elapsed - real_elapsed).as_secs_f64() * 1000.0,
        },
        Err(_) => f64::NAN,
    }
}
