use mqtt_client::Client;

use super::{CliError, Duration, Instant, PublisherCfg};
/// Publish messages at the configured rate.
///
/// # Errors
/// Return [`CliError`] for connection or progress-template failures.
pub(super) async fn bench_publisher(cfg: PublisherCfg) -> Result<(), CliError> {
    let PublisherCfg {
        connection,
        rate,
        duration,
        payload,
        qos,
        counters,
        quiet,
        generate,
        worker,
        rng,
        conn_index,
    } = cfg;
    let mut rng = *rng;
    // Unique client IDs prevent publishers from taking over each other's sessions.
    let cfg = connection.client_config(format!("bench-w{worker}-pub-{conn_index}"));
    let (client, mut events) = Client::connect(cfg).await?;
    crate::conn::wait_connected(&mut events, 10).await?;
    counters
        .publishers_ready
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let e2e = counters.e2e.load(std::sync::atomic::Ordering::Relaxed);
    let event_task = if e2e {
        let counters = counters.clone();
        Some(tokio::spawn(async move {
            while let Some(event) = events.recv().await {
                if matches!(event, mqtt_client::ClientEvent::Published { .. }) {
                    counters
                        .pubacks
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
        }))
    } else {
        // This publisher does not consume events; close the receiver to avoid backpressure.
        drop(events);
        None
    };
    let start_barrier = counters
        .barrier
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone();
    if let Some(barrier) = start_barrier {
        barrier.wait().await;
    }
    let start = Instant::now();
    let deadline = start + Duration::from_secs(duration);
    if rate == 0 {
        counters.mark_hold_started();
        tokio::time::sleep_until(deadline.into()).await;
        wait_finished(&counters).await;
        return Ok(());
    }
    let fixed_topic = super::fixed_topic(worker);
    // Progress requires a terminal, enabled terminal effects, and nonquiet mode.
    let show_progress =
        crate::style::stderr_is_tty() && !crate::style::auto_disabled_by_env() && !quiet;
    let target = if show_progress {
        indicatif::ProgressDrawTarget::stderr()
    } else {
        indicatif::ProgressDrawTarget::hidden()
    };
    // Report invalid progress templates rather than silently changing the display.
    let template = format!(
        "{} [{{bar:24}}] {{percent}}%  {{pos}}/{{len}} {}",
        crate::i18n::t("cli-progress-label"),
        crate::i18n::t("cli-seconds-unit")
    );
    let style = match indicatif::ProgressStyle::with_template(&template) {
        Ok(s) => s.progress_chars("#-"),
        Err(e) => {
            return Err(CliError::General(crate::i18n::detail(
                "cli-progress-error",
                &e.to_string(),
            )));
        }
    };
    let pb = indicatif::ProgressBar::with_draw_target(Some(duration), target).with_style(style);
    let mut seq = 0u64;

    // Compute due messages from elapsed time; timer granularity only controls catch-up.
    // This avoids limiting the requested rate to one message per timer tick.
    let mut sent: u64 = 0;
    // Low-rate connections should sleep between sends instead of polling at full speed.
    let period = (Duration::from_secs(1) / rate).max(Duration::from_micros(500));
    // Allow for coarse OS timers at high rates without batching low-rate sends.
    let batch = u64::from(rate).div_ceil(50);
    let mut wake = start + period;
    loop {
        tokio::time::sleep_until(wake.min(deadline).into()).await;
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let due = ((now - start).as_secs_f64() * f64::from(rate)) as u64;
        // A shared stall can leave every connection in debt at once. Repay it
        // over multiple wakes, keeping the original schedule and deadline.
        let backlog = due.saturating_sub(sent).min(batch);
        let next_due =
            start + Duration::from_secs_f64((sent + backlog + 1) as f64 / f64::from(rate));
        wake = next_due.max(now + (period / 2).max(Duration::from_micros(500)));
        for _ in 0..backlog {
            if Instant::now() >= deadline {
                break;
            }
            sent += 1;
            // Randomize topics and payloads to avoid deterministic cache artifacts.
            let (topic, mut body) = if generate {
                let t = format!("bench/w{worker}/{seq}");
                seq += 1;
                (t, rng.gen_payload(payload.len().max(1)))
            } else {
                (fixed_topic.clone(), payload.clone())
            };
            if e2e && body.len() >= 8 {
                let nanos = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos() as u64;
                body[..8].copy_from_slice(&nanos.to_be_bytes());
            }
            let t0 = Instant::now();
            match client.publish(topic, body, qos, false).await {
                Ok(mqtt_client::PublishResult::Sent) => {
                    let lat = t0.elapsed().as_secs_f64() * 1000.0;
                    counters
                        .published
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if let Ok(mut g) = counters.latencies.lock() {
                        g.push(lat);
                    }
                }
                Ok(mqtt_client::PublishResult::QueuedOffline) => {
                    return Err(CliError::Connect(crate::i18n::t("cli-offline-queued")));
                }
                Ok(_) => {
                    counters
                        .dropped
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                Err(_) => {
                    counters
                        .dropped
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
        }
        pb.set_position(start.elapsed().as_secs_f64().min(duration as f64) as u64);
    }
    // Clear visible progress; hidden progress requires no output.
    pb.finish_and_clear();
    wait_finished(&counters).await;
    if e2e {
        let target = counters
            .published
            .load(std::sync::atomic::Ordering::Relaxed);
        let drain_deadline = Instant::now() + Duration::from_secs(30);
        while counters.pubacks.load(std::sync::atomic::Ordering::Relaxed) < target
            && Instant::now() < drain_deadline
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        client.disconnect().await;
        if let Some(task) = event_task {
            let _ = tokio::time::timeout(Duration::from_secs(1), task).await;
        }
    }
    Ok(())
}

async fn wait_finished(counters: &super::Counters) {
    let barrier = counters
        .finished_barrier
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone();
    if let Some(barrier) = barrier {
        barrier.wait().await;
    }
}
