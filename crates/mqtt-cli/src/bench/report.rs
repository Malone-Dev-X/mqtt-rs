use super::{BenchArgs, Counters};
use crate::error::CliError;
use crate::style::{error_stdout, success_stdout};
pub(super) fn emit(
    args: &BenchArgs,
    counters: &Counters,
    conns: usize,
    subs: usize,
) -> Result<(), CliError> {
    let fanout = if args.fanout == 0 { subs } else { args.fanout };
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
    // Expected deliveries are publications multiplied by the declared fanout.
    //
    // Fanout defaults to the actual subscriber topology; an explicit value
    // remains the caller's verification contract.
    let expected = published * fanout as u64;
    let delivered_pct = if expected > 0 {
        delivered as f64 / expected as f64 * 100.0
    } else {
        100.0
    };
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
        format!("delivered:     {delivered}  ({delivered_pct:.1}% of {expected} expected)"),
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
    ];
    for line in &lines {
        if !crate::output::emit_line(line)? {
            break;
        }
    }
    Ok(())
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
