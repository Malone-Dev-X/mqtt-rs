use clap::Args;
/// Benchmark arguments.
#[derive(Debug, Args)]
pub struct BenchArgs {
    /// Concurrent publisher connections per process.
    #[arg(long, default_value_t = 1)]
    pub connections: usize,
    /// Subscriber connections; defaults to connections.
    #[arg(long, default_value_t = 0)]
    pub subscribers: usize,
    /// Expected deliveries per publication; defaults to subscribers.
    #[arg(long, default_value_t = 0)]
    pub fanout: usize,
    /// Publication rate in messages per second; 0 holds connected clients without publishing.
    #[arg(long, default_value_t = 100)]
    pub rate: u32,
    /// Duration in seconds.
    #[arg(long, default_value_t = 10)]
    pub duration: u64,
    /// QoS level (0/1/2).
    #[arg(long, default_value_t = 0)]
    pub qos: u8,
    /// Payload size in bytes.
    #[arg(long, default_value_t = 1024)]
    pub payload_size: usize,
    /// Worker process count; the parent merges their invariant reports.
    #[arg(long, default_value_t = 1)]
    pub processes: usize,
    /// Internal worker identifier, used to distinguish client IDs.
    #[arg(long, default_value_t = 0)]
    pub worker: usize,
    /// Generate random topics and payloads with Xorshift.
    #[arg(long)]
    pub generate: bool,
    /// Measure receiver-observed QoS 1 end-to-end latency with embedded send timestamps.
    #[arg(long)]
    pub e2e: bool,
    /// Internal single-process progress snapshot for the Linux long-run driver.
    #[arg(long, hide = true, conflicts_with = "processes")]
    pub progress_file: Option<std::path::PathBuf>,
    /// TLS and authentication options for the client connection.
    #[command(flatten)]
    pub client: crate::conn::ClientOptions,
}
