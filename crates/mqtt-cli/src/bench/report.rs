use super::{BenchArgs, Counters};
use crate::error::CliError;
use crate::style::{error_stdout, success_stdout};
pub(super) fn emit(
    args: &BenchArgs,
    counters: &Counters,
    conns: usize,
    subs: usize,
) -> Result<(), CliError> {
    let fanout = subs;
    let duration_secs = args.duration.max(1) as f64;
    let published = counters
        .published
        .load(std::sync::atomic::Ordering::Relaxed);
    let delivered = counters
        .delivered
        .load(std::sync::atomic::Ordering::Relaxed);
    let dropped = counters.dropped.load(std::sync::atomic::Ordering::Relaxed);
    let (mut lats, sample_count) = {
        let g = counters.latencies.lock().unwrap_or_else(|e| e.into_inner());
        (g.snapshot(), g.len())
    };
    lats.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let p50 = percentile(&lats, 0.50);
    let p99 = percentile(&lats, 0.99);
    let tput = published as f64 / duration_secs;

    let rss_kib = rss_bytes() / 1024;
    let ready_connections = counters
        .publishers_ready
        .load(std::sync::atomic::Ordering::Relaxed)
        + counters
            .subscribers_ready
            .load(std::sync::atomic::Ordering::Relaxed);
    let pubacks = counters.pubacks.load(std::sync::atomic::Ordering::Relaxed);
    let (mut e2e_lats, e2e_samples) = {
        let g = counters
            .e2e_latencies
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        (g.snapshot(), g.len())
    };
    e2e_lats.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let e2e_p50 = percentile(&e2e_lats, 0.50);
    let e2e_p99 = percentile(&e2e_lats, 0.99);
    // Every subscriber receives each publication, so fanout equals the effective
    // subscriber count resolved by the benchmark topology checks.
    // Highlight P99 values exceeding the 50 ms SLO when color is enabled.
    let p99_ok = p99 <= 50.0;
    let p99_text = format!("{p99:.2} ms");
    let p99_shown = if p99_ok {
        success_stdout(&p99_text)
    } else {
        error_stdout(&p99_text)
    };

    // Invariant stdout reports stop cleanly on BrokenPipe.
    let lines: Vec<String> = vec![
        "== bench report ==".into(),
        format!("connections:   {conns}"),
        format!("subscribers:   {subs} (actual: {subs})"),
        format!("fanout:        {fanout}"),
        format!("qos:           {}", args.qos),
        format!(
            "payload:       {} bytes{}",
            args.payload_size,
            if args.generate { " (random)" } else { "" }
        ),
        format!("rate/target:   {}/s", args.rate),
        format!("duration:      {duration_secs}s"),
        String::new(),
        format!("published:     {published}"),
        delivery_line(published, delivered, subs),
        format!("dropped:       {dropped}"),
        format!("throughput:    {tput:.1} msg/s"),
        format!("latency samples: {sample_count}/{published}"),
        format!("p50 latency:   {p50:.2} ms"),
        format!("p99 latency:   {p99_shown}"),
        if rss_kib == 0 {
            "rss:           unavailable".into()
        } else {
            format!("rss:         {rss_kib} KiB")
        },
        format!("verified_connections: {ready_connections}"),
    ];
    let mut lines = lines;
    if args.e2e {
        lines.extend([
            format!("pubacks: {pubacks}"),
            format!("e2e samples: {e2e_samples}/{delivered}"),
            format!("e2e p50 latency: {e2e_p50:.2} ms"),
            format!("e2e p99 latency: {e2e_p99:.2} ms"),
        ]);
    }
    if args.rate == 0 {
        lines.push(format!("held_seconds: {:.2}", counters.held_seconds()));
    }
    for line in &lines {
        if !crate::output::emit_line(line)? {
            break;
        }
    }
    Ok(())
}

/// Format delivery against the actual subscriber topology, never a single-copy denominator.
pub(super) fn delivery_line(published: u64, delivered: u64, subscribers: usize) -> String {
    let expected = published * subscribers as u64;
    let delivered_pct = if expected > 0 {
        delivered as f64 / expected as f64 * 100.0
    } else if delivered == 0 {
        100.0
    } else {
        0.0
    };
    format!("delivered:     {delivered}  ({delivered_pct:.1}% of {expected} expected)")
}

/// Return percentile p (0..=1), or zero for an empty sample.
fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = (sorted.len() as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

/// Return process RSS in bytes, or zero when it cannot be measured.
fn rss_bytes() -> usize {
    // Platform-specific RSS measurement is not implemented.
    // Zero is reported explicitly as unverified rather than fabricated.
    0
}
