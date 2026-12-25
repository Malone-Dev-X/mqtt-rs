//! Load benchmark reporting throughput, P50/P99 latency, and memory.
//!
//! Concurrent publisher/subscriber clients exchange payloads at the requested rate.
//! Reports use invariant stdout data; human diagnostics use stderr.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use mqtt_proto::qos::QoS;
use tokio::task::JoinSet;

use crate::conn::ClientConnection;
use crate::error::CliError;
use crate::topic::parse_qos;

mod latency;
mod progress;
use latency::LatencySamples;

#[cfg(test)]
mod tests;

mod args;
mod publisher;
mod report;
mod subscriber;
mod workers;
pub use args::BenchArgs;
use publisher::bench_publisher;
use subscriber::{bench_subscriber, check_subscriber, drain_subscribers};
use workers::run_multi;
/// Dependency-free Xorshift generator for --generate.
struct Xorshift(u64);

impl Xorshift {
    fn new() -> Self {
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x9E37_79B9_7F4A_7C15);
        Self(seed | 1)
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn gen_payload(&mut self, size: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(size);
        while out.len() < size {
            out.extend_from_slice(&self.next().to_le_bytes());
        }
        out.truncate(size);
        out
    }
}

/// Publisher task configuration, including random-stream settings and shared counters.
struct PublisherCfg {
    connection: std::sync::Arc<ClientConnection>,
    rate: u32,
    duration: u64,
    payload: Vec<u8>,
    qos: QoS,
    counters: std::sync::Arc<Counters>,
    quiet: bool,
    generate: bool,
    worker: usize,
    rng: Box<Xorshift>,
    /// Publisher connection index for unique client IDs.
    conn_index: usize,
}

struct Counters {
    published: std::sync::atomic::AtomicU64,
    delivered: std::sync::atomic::AtomicU64,
    dropped: std::sync::atomic::AtomicU64,
    publishers_ready: std::sync::atomic::AtomicU64,
    subscribers_ready: std::sync::atomic::AtomicU64,
    subscription_changed: tokio::sync::Notify,
    latencies: Mutex<LatencySamples>,
}

impl Counters {
    fn new() -> Self {
        Self {
            published: std::sync::atomic::AtomicU64::new(0),
            delivered: std::sync::atomic::AtomicU64::new(0),
            dropped: std::sync::atomic::AtomicU64::new(0),
            publishers_ready: std::sync::atomic::AtomicU64::new(0),
            subscribers_ready: std::sync::atomic::AtomicU64::new(0),
            subscription_changed: tokio::sync::Notify::new(),
            latencies: Mutex::new(LatencySamples::new()),
        }
    }
}

fn publisher_rate(rate: u32, connections: usize, index: usize) -> u32 {
    let rate = rate as usize;
    (rate / connections + usize::from(index < rate % connections)) as u32
}

fn fixed_topic(worker: usize) -> String {
    if worker == 0 {
        "bench/x".into()
    } else {
        format!("bench/w{worker}/x")
    }
}

/// Resolve the effective subscriber count; every subscriber receives each publication.
fn resolve_subscribers(args: &BenchArgs) -> Result<usize, CliError> {
    if args.subscribers > 0 && args.fanout > 0 && args.subscribers != args.fanout {
        let subscribers = args.subscribers.to_string();
        let fanout = args.fanout.to_string();
        return Err(CliError::Usage(crate::i18n::f(
            "cli-bench-fanout-mismatch",
            &[
                ("subscribers", mqtt_i18n::Value::Text(&subscribers)),
                ("fanout", mqtt_i18n::Value::Text(&fanout)),
            ],
        )));
    }
    Ok(if args.subscribers > 0 {
        args.subscribers
    } else if args.fanout > 0 {
        args.fanout
    } else {
        args.connections.max(1)
    })
}

/// Run the benchmark; quiet mode suppresses stderr metadata and progress.
///
/// # Errors
/// Return [`CliError`] for invalid arguments or connection failures.
pub async fn run(
    args: &BenchArgs,
    connection: &ClientConnection,
    quiet: bool,
) -> Result<(), CliError> {
    let qos = parse_qos(&args.qos.to_string())?;
    if args.rate == 0 {
        return Err(CliError::Usage(crate::i18n::t("cli-invalid-rate")));
    }
    let conns = args.connections.max(1);
    let subs = resolve_subscribers(args)?;
    // Spawn single-process workers and merge their stdout reports.
    if args.processes.max(1) > 1 {
        return run_multi(args, connection, subs);
    }
    let connection = std::sync::Arc::new(connection.clone());
    let payload = vec![0x41u8; args.payload_size];
    let counters = std::sync::Arc::new(Counters::new());
    let started = Instant::now();
    progress::write(args.progress_file.as_deref(), &counters, started)?;
    // Honor the actual subscriber count independently of publisher connections.
    let mut sub_tasks = JoinSet::new();
    for i in 0..subs {
        let counters = counters.clone();
        let client_id = format!("bench-w{}-sub-{i}", args.worker);
        let filter = if args.generate {
            format!("bench/w{}/+", args.worker)
        } else {
            fixed_topic(args.worker)
        };
        // Only the long-run driver asks for stall diagnostics; correctness
        // gates keep stderr empty.
        let report_stalls = args.progress_file.is_some();
        sub_tasks.spawn(bench_subscriber(
            connection.clone(),
            client_id,
            qos,
            counters,
            filter,
            report_stalls,
        ));
    }
    subscriber::wait_ready(&mut sub_tasks, &counters, subs).await?;

    // Split the requested publication rate across concurrent publisher tasks.
    let mut pub_tasks = JoinSet::new();
    for i in 0..conns {
        pub_tasks.spawn(bench_publisher(PublisherCfg {
            connection: connection.clone(),
            rate: publisher_rate(args.rate, conns, i),
            duration: args.duration,
            payload: payload.clone(),
            qos,
            counters: counters.clone(),
            quiet,
            generate: args.generate,
            worker: args.worker,
            rng: Box::new(Xorshift::new()),
            conn_index: i,
        }));
    }

    // Keep progress observable while waiting on publishers, including a stalled one.
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    while !pub_tasks.is_empty() {
        tokio::select! {
            Some(result) = sub_tasks.join_next() => check_subscriber(result)?,
            Some(result) = pub_tasks.join_next() => {
                result.map_err(|e| {
                    CliError::General(crate::i18n::detail("cli-publisher-join", &e.to_string()))
                })??;
            }
            _ = tick.tick(), if args.progress_file.is_some() => {
                progress::write(args.progress_file.as_deref(), &counters, started)?;
            }
        }
    }
    drain_subscribers(&mut sub_tasks).await?;
    progress::write(args.progress_file.as_deref(), &counters, started)?;

    report::emit(args, &counters, conns, subs)
}
