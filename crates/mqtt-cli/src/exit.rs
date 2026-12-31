//! Process exit codes and stderr logging.

use std::process::ExitCode;

use tracing_subscriber::EnvFilter;

use crate::{Cli, Command};

/// Success.
pub const OK: u8 = 0;
/// General failure.
pub const GENERAL: u8 = 1;
/// Usage error.
pub const USAGE: u8 = 2;
/// Connection failure.
pub const CONNECT: u8 = 3;
/// Protocol failure.
pub const PROTOCOL: u8 = 4;

/// Initialize tracing; stdout remains reserved for data.
///
/// Stderr formatting is suppressed by `quiet`, while the OTLP capture layer stays installed so
/// a broker configured with `[otlp]` can export telemetry without stderr output.
pub fn init_tracing(verbose: u8, quiet: bool) {
    let default = match verbose {
        0 => "info",
        1 => "debug",
        _ => "trace",
    };
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default));
    let fmt = (!quiet).then(|| {
        tracing_subscriber::fmt::layer()
            .event_format(crate::i18n::tracing::Localized)
            .with_writer(std::io::stderr)
    });
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    let subscriber = tracing_subscriber::registry()
        .with(filter)
        .with(fmt)
        .with(mqtt_broker::otlp::capture_layer());
    let _ = subscriber.try_init();
}

/// Execute the CLI and map the result to an exit code.
pub fn run(cli: Cli) -> ExitCode {
    let quiet = cli.quiet;
    // Client commands resolve connection fields from options, -u, -p, and the
    // configured default profile. Management commands never resolve a profile.
    let uri = cli.uri.clone();
    let profile = cli.profile.clone();
    let code = match cli.command {
        Command::Broker(a) => run_broker_cmd(a, &uri),
        Command::Pub(a) => match resolve_connection(uri, profile.as_deref(), &a.client) {
            Ok(connection) => run_pub_cmd(a, &connection, quiet),
            Err(error) => error.report(),
        },
        Command::Sub(a) => match resolve_connection(uri, profile.as_deref(), &a.client) {
            Ok(connection) => run_sub_cmd(a, &connection),
            Err(error) => error.report(),
        },
        Command::Bench(a) => match resolve_connection(uri, profile.as_deref(), &a.client) {
            Ok(connection) => run_bench_cmd(a, &connection, quiet),
            Err(error) => error.report(),
        },
        Command::Config(a) => {
            let path = default_config_path();
            match crate::config::run(&a, &path) {
                Ok(()) => OK,
                Err(e) => e.report(),
            }
        }
        Command::AuthHash(a) => match crate::auth_hash::run(&a) {
            Ok(()) => OK,
            Err(e) => e.report(),
        },
        Command::Completions(a) => {
            crate::completions::run(&a);
            OK
        }
    };
    ExitCode::from(code)
}

/// Report a runtime initialization error and return GENERAL.
fn io_exit(e: std::io::Error) -> u8 {
    crate::error::CliError::Runtime(e).report()
}

/// Run the broker until SIGINT (or SIGTERM on Unix) with the requested runtime worker count.
fn run_broker_cmd(a: crate::broker::BrokerArgs, _uri: &Option<String>) -> u8 {
    let workers = match a.workers {
        Some(w) => w,
        None => crate::broker::load_base_config(&a.config)
            .map(|c| c.worker_threads)
            .unwrap_or(0),
    };
    let inner: Result<(), crate::error::CliError> = match block_on(crate::broker::run(&a), workers)
    {
        Ok(r) => r,
        Err(e) => return io_exit(e),
    };
    match inner {
        Ok(()) => OK,
        Err(e) => e.report(),
    }
}

/// Report a client-command failure and suggest recovery for connection errors.
fn report_client(e: crate::error::CliError) -> u8 {
    e.report()
}

fn run_pub_cmd(
    a: crate::publisher::PubArgs,
    connection: &crate::conn::ClientConnection,
    quiet: bool,
) -> u8 {
    let inner: Result<(), crate::error::CliError> =
        match block_on(crate::publisher::run(&a, connection, quiet), 0) {
            Ok(r) => r,
            Err(e) => return io_exit(e),
        };
    match inner {
        Ok(()) => OK,
        Err(e) => report_client(e),
    }
}

fn run_sub_cmd(a: crate::sub::SubArgs, connection: &crate::conn::ClientConnection) -> u8 {
    let inner: Result<(), crate::error::CliError> =
        match block_on(crate::sub::run(&a, connection), 0) {
            Ok(r) => r,
            Err(e) => return io_exit(e),
        };
    match inner {
        Ok(()) => OK,
        Err(e) => report_client(e),
    }
}

fn run_bench_cmd(
    a: crate::bench::BenchArgs,
    connection: &crate::conn::ClientConnection,
    quiet: bool,
) -> u8 {
    let inner: Result<(), crate::error::CliError> =
        match block_on(crate::bench::run(&a, connection, quiet), 0) {
            Ok(r) => r,
            Err(e) => return io_exit(e),
        };
    match inner {
        Ok(()) => OK,
        Err(e) => report_client(e),
    }
}

/// Build a multithreaded Tokio runtime and execute a future.
///
/// Zero workers uses Tokio's system default; an explicit count supports reproducible benchmarks.
///
/// # Errors
/// Return an I/O error if runtime creation fails.
fn block_on<F: std::future::Future>(
    fut: F,
    worker_threads: usize,
) -> Result<F::Output, std::io::Error> {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    if worker_threads > 0 {
        builder.worker_threads(worker_threads);
    }
    let runtime = builder.build()?;
    Ok(runtime.block_on(fut))
}

/// Resolve client connection settings from options, explicit URI, and profiles.
///
/// An explicit `-u` without `-p` skips profile loading; an explicit `-p` must
/// exist even when `-u` overrides its URI.
fn resolve_connection(
    explicit_uri: Option<String>,
    profile_name: Option<&str>,
    options: &crate::conn::ClientOptions,
) -> Result<crate::conn::ClientConnection, crate::error::CliError> {
    let mut profile = None;
    if profile_name.is_some() || explicit_uri.is_none() {
        let config = crate::config::ConfigFile::load(&default_config_path())?;
        let selected = match profile_name {
            Some(name) => Some(name.to_owned()),
            None => config.default.clone(),
        };
        if let Some(name) = selected {
            profile = Some(config.profile(&name)?.clone());
        }
    }
    crate::conn::ClientConnection::resolve(explicit_uri, profile.as_ref(), options)
}

fn default_config_path() -> std::path::PathBuf {
    std::env::var("MQTT_CLI_HOME")
        .ok()
        .map(std::path::PathBuf::from)
        .or_else(|| {
            std::env::var("USERPROFILE")
                .ok()
                .map(|u| std::path::PathBuf::from(u).join(".mqtt").join("cli.toml"))
        })
        .unwrap_or_else(|| std::path::PathBuf::from(".mqtt-cli.toml"))
}
