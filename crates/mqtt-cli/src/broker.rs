//! Start and manage a broker process.

use std::sync::Arc;

use mqtt_broker::{expiry_sweep_loop, shared_with_backend};

use crate::error::CliError;
use crate::style::{broker_banner, success_style, warning_style};

mod args;
mod config;
mod listeners;
mod metrics;
#[cfg(test)]
#[path = "broker/tests.rs"]
mod tests;

pub use args::BrokerArgs;
pub(crate) use config::load_base_config;
use config::{apply_cli_overrides, validate_config, validate_security_mode};
use listeners::{TlsMaterial, bind_listeners_with_security};
use metrics::install_metrics_recorder;
use tokio::net::TcpListener;

/// Start the broker and run until SIGINT or, on Unix, SIGTERM.
///
/// # Errors
/// Return [`CliError`] for configuration, listener, or runtime failures.
pub async fn run(args: &BrokerArgs) -> Result<(), CliError> {
    let mut cfg = load_base_config(&args.config)?;
    apply_cli_overrides(&mut cfg, args);
    if cfg.listeners.is_empty() {
        return Err(CliError::Usage(crate::i18n::t("cli-no-listeners")));
    }
    validate_config(&cfg)?;
    validate_security_mode(&cfg, args.production)?;

    // Validate runtime-only OTLP material (CA parsing/TLS setup) before any listener binds.
    let prepared_otlp = cfg
        .otlp
        .as_ref()
        .map(mqtt_broker::otlp::PreparedOtlp::prepare)
        .transpose()
        .map_err(CliError::BrokerStartup)?;

    // Warn about development-only authentication and listener settings (ADR-0015).
    if !cfg.is_production_safe() {
        if cfg.has_external_plaintext_listener() {
            crate::i18n::status(&warning_style(&crate::i18n::t("cli-broker-unsafe")));
        } else {
            crate::i18n::status(&warning_style(&crate::i18n::t("cli-broker-local")));
        }
    }

    // The startup banner uses stderr and terminal-aware styling.
    crate::i18n::status(&broker_banner(&cfg.listeners));

    let listener_addrs = cfg.listeners.clone();
    let tls = TlsMaterial {
        cert: cfg.tls_cert.clone(),
        key: cfg.tls_key.clone(),
        client_ca: cfg.tls_client_ca.clone(),
    };
    let sweep_interval = cfg.expiry_sweep_interval;
    let listener_security = cfg.listener_security.clone();
    let ops_listen = cfg.ops_listen;
    let ops_options = if ops_listen.is_some() {
        let auth_token = match cfg.ops_auth_token_file.as_deref() {
            Some(path) if !path.trim().is_empty() => Some(
                mqtt_broker::ops::load_auth_token_file(path).map_err(CliError::BrokerStartup)?,
            ),
            _ => None,
        };
        let ops_cert = cfg
            .ops_tls_cert
            .as_deref()
            .filter(|path| !path.trim().is_empty());
        let ops_key = cfg
            .ops_tls_key
            .as_deref()
            .filter(|path| !path.trim().is_empty());
        let tls = match (ops_cert, ops_key) {
            (Some(cert), Some(key)) => Some(
                mqtt_broker::ops::OpsTlsConfig::from_paths(cert, key)
                    .map_err(CliError::BrokerStartup)?,
            ),
            _ => None,
        };
        mqtt_broker::ops::OpsOptions { auth_token, tls }
    } else {
        mqtt_broker::ops::OpsOptions::default()
    };
    let ops_tls_enabled = ops_options.tls.is_some();
    let otlp_metrics = cfg.otlp.as_ref().is_some_and(|otlp| otlp.metrics);
    let ops_recorder = if args.metrics || ops_listen.is_some() || otlp_metrics {
        install_metrics_recorder(args.metrics, args.metrics_interval).unwrap_or_default()
    } else {
        mqtt_broker::SnapshotRecorder::new()
    };
    let otlp_recorder = ops_recorder.clone();
    // The CLI owns its own `--production` hard gate and development warning above; once it
    // reaches this point a non-production-safe configuration is an explicit dev choice, so it
    // opts out of the library-level listener guard (which otherwise refuses non-safe configs).
    cfg.allow_insecure_listener = true;
    let initial_config = cfg.clone();
    let shared = shared_with_backend(cfg).map_err(CliError::BrokerStartup)?;

    // Bind the optional operations endpoint before starting MQTT accept loops so a bind
    // failure exits without a partially serving broker.
    let ops_listener = if let Some(addr) = ops_listen {
        let listener = TcpListener::bind(addr).await.map_err(|error| {
            CliError::Connect(crate::i18n::detail(
                "cli-bind-error",
                &format!("{addr}: {error}"),
            ))
        })?;
        Some((addr, listener))
    } else {
        None
    };
    // Register OTLP capture before listener accept loops can spawn connection spans, so
    // startup connections retain trace context and emit spans instead of logs only.
    let otlp = prepared_otlp.map(|prepared| prepared.start(Arc::clone(&shared), otlp_recorder));
    let listeners = bind_listeners_with_security(
        &listener_addrs,
        &tls,
        &listener_security,
        Arc::clone(&shared),
    )
    .await?;
    let ops = ops_listener.map(|(addr, listener)| {
        let scheme = if ops_tls_enabled { "https" } else { "http" };
        crate::i18n::status(&crate::i18n::detail(
            "cli-listening",
            &format!("{scheme}://{addr} (ops)"),
        ));
        let shared = Arc::clone(&shared);
        tokio::spawn(async move {
            if let Err(error) =
                mqtt_broker::ops::serve_with_options(listener, shared, ops_recorder, ops_options)
                    .await
            {
                crate::i18n::status(&warning_style(&crate::i18n::detail(
                    "cli-ops-error",
                    &error.to_string(),
                )));
            }
        })
    });

    // Periodically remove expired persistent sessions (ADR-0011).
    let sweep = tokio::spawn(expiry_sweep_loop(Arc::clone(&shared), sweep_interval));
    // Refresh `$SYS/#` counters for subscribers of the running broker.
    let sys = tokio::spawn(mqtt_broker::system_topic_loop(
        Arc::clone(&shared),
        std::time::Duration::from_secs(5),
    ));
    let reload = tokio::spawn(reload_config_loop(
        args.clone(),
        Arc::clone(&shared),
        initial_config,
    ));
    shutdown_signal().await;
    crate::i18n::status(&success_style(&crate::i18n::t("cli-shutting-down")));
    sweep.abort();
    let _ = sweep.await;
    sys.abort();
    let _ = sys.await;
    reload.abort();
    let _ = reload.await;
    let result = stop_listeners(listeners, &shared).await;
    if let Some(task) = ops {
        task.abort();
        let _ = task.await;
    }
    if let Some(otlp) = otlp {
        otlp.shutdown().await;
    }
    result
}

async fn reload_config_loop(
    args: BrokerArgs,
    shared: Arc<mqtt_broker::BrokerShared>,
    initial_config: mqtt_broker::BrokerConfig,
) {
    let watch_config = args.config.is_some();
    let watches_dependencies = !security_dependency_paths(&initial_config).is_empty();
    if !watch_config && !watches_dependencies {
        return;
    }
    let mut last_attempted: Option<ReloadSnapshot> = None;
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
    loop {
        interval.tick().await;
        let snapshot = reload_snapshot(&args, &initial_config);
        if last_attempted.as_ref() == Some(&snapshot) {
            continue;
        }
        last_attempted = Some(snapshot);
        if reload_once(&args, &shared, &initial_config) {
            tracing::info!(
                i18n_id = "cli-broker-config-reloaded",
                message = %crate::i18n::t("cli-broker-config-reloaded")
            );
        } else {
            tracing::warn!(
                i18n_id = "cli-broker-invalid-reload",
                message = %crate::i18n::t("cli-broker-invalid-reload")
            );
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ReloadSnapshot {
    config: Option<Vec<u8>>,
    dependencies: Vec<(String, Option<Vec<u8>>)>,
}

fn reload_snapshot(
    args: &BrokerArgs,
    initial_config: &mqtt_broker::BrokerConfig,
) -> ReloadSnapshot {
    let config = args
        .config
        .as_ref()
        .map(std::fs::read)
        .transpose()
        .ok()
        .flatten();
    let mut paths = security_dependency_paths(initial_config);
    if let Some(bytes) = &config
        && let Ok(text) = std::str::from_utf8(bytes)
        && let Ok(mut parsed) = toml::from_str::<mqtt_broker::BrokerConfig>(text)
    {
        apply_cli_overrides(&mut parsed, args);
        paths.extend(security_dependency_paths(&parsed));
    }
    paths.sort();
    paths.dedup();
    let dependencies = paths
        .into_iter()
        .map(|path| {
            let content = std::fs::read(&path).ok();
            (path, content)
        })
        .collect();
    ReloadSnapshot {
        config,
        dependencies,
    }
}

fn security_dependency_paths(config: &mqtt_broker::BrokerConfig) -> Vec<String> {
    let mut paths = Vec::new();
    let mut push = |path: &Option<String>| {
        if let Some(path) = path.as_deref().filter(|path| !path.trim().is_empty()) {
            paths.push(path.to_owned());
        }
    };
    push(&config.auth_file);
    push(&config.acl_file);
    push(&config.tls_cert);
    push(&config.tls_key);
    push(&config.tls_client_ca);
    for security in config.listener_security.values() {
        push(&security.auth_file);
        push(&security.tls_cert);
        push(&security.tls_key);
        push(&security.tls_client_ca);
    }
    paths
}

/// Apply one effective snapshot with the same CLI overrides and gates as startup.
fn reload_once(
    args: &BrokerArgs,
    shared: &mqtt_broker::BrokerShared,
    initial_config: &mqtt_broker::BrokerConfig,
) -> bool {
    let mut config = match &args.config {
        Some(path) => {
            let Ok(bytes) = std::fs::read(path) else {
                return false;
            };
            let Ok(text) = std::str::from_utf8(&bytes) else {
                return false;
            };
            let Ok(config) = toml::from_str::<mqtt_broker::BrokerConfig>(text) else {
                return false;
            };
            config
        }
        None => initial_config.clone(),
    };
    apply_cli_overrides(&mut config, args);
    // The CLI owns its production guard and sets this startup-only opt-out once at startup.
    config.allow_insecure_listener = initial_config.allow_insecure_listener;
    if validate_config(&config).is_err()
        || validate_security_mode(&config, args.production).is_err()
    {
        return false;
    }
    shared.apply_reload(&config).is_ok()
}

/// Wait for the process termination signal used by terminals and service managers.
async fn shutdown_signal() {
    #[cfg(unix)]
    if let Ok(mut terminate) =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}

/// Request shutdown, then join every accept task and surface the first failure.
async fn stop_listeners(
    listeners: Vec<tokio::task::JoinHandle<Result<(), mqtt_broker::BrokerError>>>,
    shared: &mqtt_broker::BrokerShared,
) -> Result<(), CliError> {
    shared.request_shutdown();
    for task in listeners {
        match task.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return Err(CliError::General(error.to_string())),
            Err(error) => return Err(CliError::General(error.to_string())),
        }
    }
    Ok(())
}
