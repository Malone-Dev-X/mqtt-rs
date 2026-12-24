//! MQTT command-line entry point.
//!
//! Commands: `broker`, `pub`, `sub`, `bench`, `config`, `auth-hash`, and `completions`.
//! Global options include URI, profile, quiet, verbosity, color, and language.
//!
//! stdout carries data, reports, and completions; stderr carries diagnostics.
//! Exit codes: 0 success, 1 general, 2 usage, 3 connection, 4 protocol.

#![forbid(unsafe_code)]

// mimalloc returns freed pages to the OS; see ADR-0019.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod auth_hash;
mod bench;
mod broker;
mod completions;
mod config;
mod conn;
mod error;
mod exit;
mod format;
mod i18n;
mod output;
mod publisher;
mod style;
mod sub;
mod topic;

pub use crate::broker::BrokerArgs;
pub use crate::publisher::PubArgs;

use clap::{Parser, Subcommand};

/// Global command-line options.
#[derive(Debug, Parser)]
#[command(name = "mqtt", version, arg_required_else_help = true)]
pub struct Cli {
    /// Presentation language: auto, en, or zh-CN.
    #[arg(long, global = true, default_value = "auto", value_name = "LANG")]
    pub lang: String,
    /// Global broker connection URI.
    #[arg(short = 'u', long = "uri", global = true, value_name = "URI")]
    pub uri: Option<String>,

    /// Connection profile name.
    #[arg(short = 'p', long = "profile", global = true, value_name = "NAME")]
    pub profile: Option<String>,

    /// Suppress metadata on stderr.
    #[arg(short = 'q', long, global = true, conflicts_with = "verbose")]
    pub quiet: bool,

    /// Increase verbosity; may be repeated.
    #[arg(short = 'v', long, global = true, action = clap::ArgAction::Count)]
    pub verbose: u8,

    /// Color mode; NO_COLOR or TERM=dumb overrides explicit color settings.
    #[arg(long, global = true, value_parser = clap::value_parser!(crate::style::ColorMode), default_value = "auto")]
    pub color: crate::style::ColorMode,

    /// Command to execute.
    #[command(subcommand)]
    pub command: Command,
}

/// Supported commands.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Start a broker.
    Broker(BrokerArgs),
    /// Publish a message.
    Pub(PubArgs),
    /// Subscribe to messages.
    Sub(sub::SubArgs),
    /// Run a load benchmark.
    Bench(bench::BenchArgs),
    /// Manage connection profiles.
    Config(config::ConfigArgs),
    /// Generate a hashed credential entry for --auth-file.
    AuthHash(crate::auth_hash::AuthHashArgs),
    /// Write a shell completion script to stdout.
    Completions(completions::CompletionsArgs),
}

fn main() -> std::process::ExitCode {
    let cli = match i18n::parse() {
        Ok(cli) => cli,
        Err(code) => return std::process::ExitCode::from(code),
    };
    crate::style::set_mode(cli.color);
    install_miette_handler();
    exit::init_tracing(cli.verbose, cli.quiet);
    exit::run(cli)
}

/// Install miette diagnostics; terminal capability and NO_COLOR control rendering.
fn install_miette_handler() {
    // Preserve an existing hook if one has already been installed.
    let _ = miette::set_hook(Box::new(|_| {
        Box::new(
            miette::MietteHandlerOpts::new()
                .terminal_links(false)
                .without_syntax_highlighting()
                .with_cause_chain()
                .build(),
        )
    }));
}
