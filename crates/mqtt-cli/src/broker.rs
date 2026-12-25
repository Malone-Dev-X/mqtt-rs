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
use listeners::{TlsMaterial, bind_listeners};
use metrics::install_metrics_recorder;
use tokio::net::TcpListener;

/// Start the broker and run until SIGINT.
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
    let ops_listen = cfg.ops_listen;
    let ops_recorder = if args.metrics || ops_listen.is_some() {
        install_metrics_recorder(args.metrics, args.metrics_interval).unwrap_or_default()
    } else {
        mqtt_broker::metrics::SnapshotRecorder::new()
    };
    // The CLI owns its own `--production` hard gate and development warning above; once it
    // reaches this point a non-production-safe configuration is an explicit dev choice, so it
    // opts out of the library-level listener guard (which otherwise refuses non-safe configs).
    cfg.allow_insecure_listener = true;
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
    let listeners = bind_listeners(&listener_addrs, &tls, Arc::clone(&shared)).await?;
    let ops = ops_listener.map(|(addr, listener)| {
        crate::i18n::status(&crate::i18n::detail(
            "cli-listening",
            &format!("http://{addr} (ops)"),
        ));
        tokio::spawn(mqtt_broker::ops::serve(
            listener,
            Arc::clone(&shared),
            ops_recorder,
        ))
    });

    // Periodically remove expired persistent sessions (ADR-0011).
    let sweep = tokio::spawn(expiry_sweep_loop(Arc::clone(&shared), sweep_interval));
    // Refresh `$SYS/#` counters for subscribers of the running broker.
    let sys = tokio::spawn(mqtt_broker::sys_topic::system_topic_loop(
        Arc::clone(&shared),
        std::time::Duration::from_secs(5),
    ));
    let _ = tokio::signal::ctrl_c().await;
    crate::i18n::status(&success_style(&crate::i18n::t("cli-shutting-down")));
    sweep.abort();
    let _ = sweep.await;
    sys.abort();
    let _ = sys.await;
    let result = stop_listeners(listeners, &shared).await;
    if let Some(task) = ops {
        task.abort();
        let _ = task.await;
    }
    result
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
