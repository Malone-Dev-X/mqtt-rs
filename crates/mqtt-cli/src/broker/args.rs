//! CLI argument model for the `broker` command.

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Args;

/// Broker command arguments.
#[derive(Debug, Clone, Args)]
pub struct BrokerArgs {
    /// Listening URI; may be repeated.
    #[arg(long)]
    pub listen: Vec<String>,
    /// Optional server certificate file for TLS listeners.
    #[arg(long)]
    pub tls_cert: Option<PathBuf>,
    /// Optional TLS private key file.
    #[arg(long)]
    pub tls_key: Option<PathBuf>,
    /// Client CA file for mutual TLS, used with the server certificate and key.
    #[arg(long)]
    pub tls_client_ca: Option<PathBuf>,
    /// JSON user/password authentication file; enables require_auth.
    #[arg(long)]
    pub auth_file: Option<PathBuf>,
    /// JSON principal publish/subscribe authorization file.
    #[arg(long)]
    pub acl_file: Option<PathBuf>,
    /// Reject configurations that are not production-safe.
    #[arg(long)]
    pub production: bool,
    /// TOML configuration file.
    #[arg(long)]
    pub config: Option<PathBuf>,
    /// Maximum concurrent clients.
    #[arg(long)]
    pub max_clients: Option<usize>,
    /// Maximum complete inbound MQTT packet size in bytes.
    #[arg(long, value_name = "BYTES")]
    pub max_packet_size: Option<u32>,
    /// Local MQTT 5 Topic Alias Maximum; 0 disables inbound aliases.
    #[arg(long, value_name = "MAX")]
    pub topic_alias_max: Option<u16>,
    /// Runtime worker threads; 0 uses Tokio's system default.
    #[arg(long)]
    pub workers: Option<usize>,
    /// Install the metrics recorder so `mqtt_*` counters/gauges are observable.
    #[arg(long)]
    pub metrics: bool,
    /// Seconds between logged metrics snapshots (requires --metrics).
    #[arg(long, default_value_t = 30, value_name = "SECONDS")]
    pub metrics_interval: u64,
    /// Optional HTTP operations listener address (/metrics, /healthz, /readyz, /api/v1).
    #[arg(long, value_name = "ADDR")]
    pub ops_listen: Option<SocketAddr>,
    /// Bearer token file protecting operations endpoints; enables authentication for all ops paths.
    #[arg(long, value_name = "FILE")]
    pub ops_auth_token_file: Option<PathBuf>,
    /// Operations HTTPS certificate file; requires --ops-tls-key.
    #[arg(long, value_name = "FILE")]
    pub ops_tls_cert: Option<PathBuf>,
    /// Operations HTTPS private key file; requires --ops-tls-cert.
    #[arg(long, value_name = "FILE")]
    pub ops_tls_key: Option<PathBuf>,
    /// Per-connection ingress PUBLISH rate limit (messages/second; 0 or omitted = off).
    #[arg(long, value_name = "RATE")]
    pub publish_rate_limit_per_conn: Option<u32>,
    /// Global ingress PUBLISH rate limit (messages/second; 0 or omitted = off).
    #[arg(long, value_name = "RATE")]
    pub publish_rate_limit_global: Option<u32>,
}
