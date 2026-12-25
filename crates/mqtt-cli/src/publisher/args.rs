//! Publication flags retain their defaults and parser constraints.

use clap::Args;
use std::path::PathBuf;

/// Publication arguments.
#[derive(Debug, Args)]
pub struct PubArgs {
    /// Publication topic.
    pub topic: String,
    /// Inline payload; use "" for empty data. Missing input prompts only on an interactive terminal.
    pub payload: Option<String>,
    /// Read binary payload from stdin.
    #[arg(long, conflicts_with = "file")]
    pub stdin: bool,
    /// Read payload from a file.
    #[arg(long, value_name = "F")]
    pub file: Option<PathBuf>,
    /// QoS level (0/1/2).
    #[arg(long, default_value_t = 0)]
    pub qos: u8,
    /// Retain the message.
    #[arg(long)]
    pub retain: bool,
    /// Input format: raw, json, hex, or base64.
    #[arg(long, default_value = "raw")]
    pub format: String,
    /// MQTT 5 user property K=V; may be repeated.
    #[arg(long = "prop", value_name = "K=V")]
    pub prop: Vec<String>,
    /// Client identifier.
    #[arg(long, default_value = "mqtt-cli-pub")]
    pub client_id: String,
    /// Wait for PUBACK at QoS 1. QoS 2 always waits for PUBCOMP.
    #[arg(long)]
    pub wait: bool,
    /// Maximum time in seconds to wait for the QoS 1/2 publication acknowledgment.
    #[arg(long, requires = "wait", value_parser = clap::value_parser!(u64).range(1..))]
    pub ack_timeout: Option<u64>,
    /// MQTT protocol version (3.1, 3.1.1, or 5.0).
    #[arg(long, value_parser = ["3.1", "3.1.1", "5.0"], default_value = "3.1.1")]
    pub protocol_version: String,
    /// Connection timeout in seconds; connection failures exit with code 3.
    #[arg(long, value_name = "S", default_value_t = 10)]
    pub connect_timeout: u64,
    /// TLS and authentication options for the client connection.
    #[command(flatten)]
    pub client: crate::conn::ClientOptions,
}
