#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::{BrokerArgs, apply_cli_overrides, run, validate_security_mode};
use clap::Parser;
use mqtt_broker::BrokerConfig;

fn empty_args() -> BrokerArgs {
    BrokerArgs {
        listen: Vec::new(),
        tls_cert: None,
        tls_key: None,
        tls_client_ca: None,
        auth_file: None,
        acl_file: None,
        production: false,
        config: None,
        max_clients: None,
        max_packet_size: None,
        workers: None,
        metrics: false,
        metrics_interval: 30,
        ops_listen: None,
        ops_auth_token_file: None,
        ops_tls_cert: None,
        ops_tls_key: None,
        publish_rate_limit_per_conn: None,
        publish_rate_limit_global: None,
    }
}

#[test]
fn rejects_require_auth_without_auth_file() {
    let config = BrokerConfig {
        require_auth: true,
        ..BrokerConfig::default()
    };

    assert!(validate_security_mode(&config, false).is_err());
}

#[test]
fn rejects_unsafe_config_in_production_mode() {
    assert!(validate_security_mode(&BrokerConfig::default(), true).is_err());
}

#[test]
fn accepts_loopback_config_with_auth_and_acl_files_in_production_mode() {
    let config = BrokerConfig {
        listeners: vec!["mqtt://127.0.0.1:1883".into()],
        require_auth: true,
        auth_file: Some("users.json".into()),
        acl_file: Some("acl.json".into()),
        ..BrokerConfig::default()
    };

    assert!(validate_security_mode(&config, true).is_ok());
}

#[test]
fn rejects_require_auth_without_source_with_localized_error() {
    let config = BrokerConfig {
        require_auth: true,
        ..BrokerConfig::default()
    };

    let Err(crate::error::CliError::Usage(message)) = validate_security_mode(&config, false) else {
        panic!("expected missing-auth-source usage error");
    };
    assert_eq!(message, crate::i18n::t("cli-broker-auth-source-required"));
}

#[test]
fn development_mode_accepts_non_production_safe_config() {
    assert!(validate_security_mode(&BrokerConfig::default(), false).is_ok());
}

#[test]
fn broker_args_parse_acl_file_and_production_flags() {
    let cli =
        crate::Cli::try_parse_from(["mqtt", "broker", "--acl-file", "acl.json", "--production"])
            .unwrap();

    let crate::Command::Broker(BrokerArgs {
        acl_file,
        production,
        ..
    }) = cli.command
    else {
        panic!("expected broker command");
    };
    assert_eq!(acl_file.as_deref(), Some(std::path::Path::new("acl.json")));
    assert!(production);
}

#[test]
fn cli_security_paths_override_toml_and_enable_authentication() {
    let cli = crate::Cli::try_parse_from([
        "mqtt",
        "broker",
        "--auth-file",
        "cli-users.json",
        "--acl-file",
        "cli-acl.json",
    ])
    .unwrap();
    let crate::Command::Broker(args) = cli.command else {
        panic!("expected broker command");
    };
    let mut config = BrokerConfig {
        auth_file: Some("toml-users.json".into()),
        acl_file: Some("toml-acl.json".into()),
        tls_cert: Some("toml-cert.pem".into()),
        tls_key: Some("toml-key.pem".into()),
        ..BrokerConfig::default()
    };

    apply_cli_overrides(&mut config, &args);

    assert_eq!(config.auth_file.as_deref(), Some("cli-users.json"));
    assert_eq!(config.acl_file.as_deref(), Some("cli-acl.json"));
    assert!(config.require_auth);
    assert_eq!(config.tls_cert.as_deref(), Some("toml-cert.pem"));
    assert_eq!(config.tls_key.as_deref(), Some("toml-key.pem"));
}

#[test]
fn max_packet_size_cli_overrides_toml_and_zero_is_rejected() {
    let cli = crate::Cli::try_parse_from(["mqtt", "broker", "--max-packet-size", "65536"]).unwrap();
    let crate::Command::Broker(args) = cli.command else {
        panic!("expected broker command");
    };
    let mut config = BrokerConfig {
        max_packet_size: 4096,
        ..BrokerConfig::default()
    };
    apply_cli_overrides(&mut config, &args);
    assert_eq!(config.max_packet_size, 65_536);
    assert!(config.validate().is_ok());

    let cli = crate::Cli::try_parse_from(["mqtt", "broker", "--max-packet-size", "0"]).unwrap();
    let crate::Command::Broker(args) = cli.command else {
        panic!("expected broker command");
    };
    let mut config = BrokerConfig::default();
    apply_cli_overrides(&mut config, &args);
    assert_eq!(
        config.validate(),
        Err(mqtt_broker::BrokerConfigError::MaxPacketSize)
    );
}

#[test]
fn toml_max_packet_size_is_loaded_and_cli_override_wins() {
    let path =
        std::env::temp_dir().join(format!("mqtt-cli-max-packet-{}.toml", std::process::id()));
    std::fs::write(&path, "max_packet_size = 2048\n").unwrap();
    let cfg = super::load_base_config(&Some(path.clone())).unwrap();
    assert_eq!(cfg.max_packet_size, 2048);

    let cli = crate::Cli::try_parse_from(["mqtt", "broker", "--max-packet-size", "4096"]).unwrap();
    let crate::Command::Broker(args) = cli.command else {
        panic!("expected broker command");
    };
    let mut cfg = cfg;
    apply_cli_overrides(&mut cfg, &args);
    assert_eq!(cfg.max_packet_size, 4096);
    let _ = std::fs::remove_file(path);
}

#[test]
fn ops_listen_cli_overrides_toml_and_invalid_value_is_usage_error() {
    let path =
        std::env::temp_dir().join(format!("mqtt-cli-ops-listen-{}.toml", std::process::id()));
    std::fs::write(&path, "ops_listen = \"127.0.0.1:9100\"\n").unwrap();
    let mut config = super::load_base_config(&Some(path.clone())).unwrap();
    assert_eq!(config.ops_listen, Some("127.0.0.1:9100".parse().unwrap()));

    let cli =
        crate::Cli::try_parse_from(["mqtt", "broker", "--ops-listen", "127.0.0.1:9090"]).unwrap();
    let crate::Command::Broker(args) = cli.command else {
        panic!("expected broker command");
    };
    apply_cli_overrides(&mut config, &args);
    assert_eq!(config.ops_listen, Some("127.0.0.1:9090".parse().unwrap()));

    let err = crate::Cli::try_parse_from(["mqtt", "broker", "--ops-listen", "not-an-addr"])
        .expect_err("invalid ops listen address must be rejected");
    assert_eq!(err.exit_code(), 2);
    let _ = std::fs::remove_file(path);
}

#[test]
fn metrics_flag_alone_does_not_enable_ops_listen() {
    let cli = crate::Cli::try_parse_from(["mqtt", "broker", "--metrics"]).unwrap();
    let crate::Command::Broker(args) = cli.command else {
        panic!("expected broker command");
    };
    let mut config = BrokerConfig::default();
    apply_cli_overrides(&mut config, &args);
    assert!(args.metrics);
    assert_eq!(config.ops_listen, None);
}

#[test]
fn toml_auth_file_enables_authentication_without_cli_override() {
    let mut config = BrokerConfig {
        auth_file: Some("toml-users.json".into()),
        ..BrokerConfig::default()
    };

    apply_cli_overrides(&mut config, &empty_args());

    assert!(config.require_auth);
}

#[tokio::test]
async fn unsafe_production_config_is_rejected_before_listener_bind() {
    let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = occupied.local_addr().unwrap();
    let mut args = empty_args();
    args.listen = vec![format!("mqtt://{address}")];
    args.production = true;

    let Err(crate::error::CliError::Usage(message)) = run(&args).await else {
        panic!("unsafe production settings should fail validation before binding");
    };
    assert_eq!(message, crate::i18n::t("cli-broker-production-unsafe"));
}

#[tokio::test]
async fn auth_file_is_loaded_before_any_listener_bind() {
    let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = occupied.local_addr().unwrap();
    let mut args = empty_args();
    args.listen = vec![format!("mqtt://{address}")];
    args.auth_file = Some(std::env::temp_dir().join("mqtt-rs-missing-auth.json"));
    args.acl_file = Some(std::env::temp_dir().join("mqtt-rs-missing-acl.json"));
    args.production = true;

    let Err(crate::error::CliError::BrokerStartup(error)) = run(&args).await else {
        panic!("missing auth file should fail before binding the listener");
    };
    let message = crate::i18n::domain::broker(&error);
    assert!(
        message.contains("--auth-file"),
        "unexpected error: {message}"
    );
}

#[tokio::test]
async fn acl_file_load_errors_are_not_reported_as_auth_file_errors() {
    let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = occupied.local_addr().unwrap();
    let auth_path = std::env::temp_dir().join(format!(
        "mqtt-rs-cli-valid-auth-{}.json",
        std::process::id()
    ));
    let entry = mqtt_broker::auth_hash::new_auth_entry(
        "alice",
        "secret",
        mqtt_broker::auth_hash::AUTH_HASH_ITERATIONS,
    );
    std::fs::write(&auth_path, format!("{{\"users\":[{entry}]}}")).unwrap();
    let mut args = empty_args();
    args.listen = vec![format!("mqtt://{address}")];
    args.auth_file = Some(auth_path.clone());
    args.acl_file = Some(std::env::temp_dir().join("mqtt-rs-missing-acl.json"));
    args.production = true;

    let result = run(&args).await;
    std::fs::remove_file(auth_path).unwrap();

    let Err(crate::error::CliError::BrokerStartup(error)) = result else {
        panic!("missing ACL file should fail while building shared state");
    };
    let message = crate::i18n::domain::broker(&error);
    assert!(
        message.contains("--acl-file"),
        "unexpected error: {message}"
    );
    assert!(
        !message.contains("--auth-file"),
        "unexpected error: {message}"
    );
}

#[tokio::test]
async fn unavailable_persistent_backend_is_rejected_before_listener_bind() {
    let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = occupied.local_addr().unwrap();
    let path = std::env::temp_dir().join(format!("mqtt-backend-{}.toml", std::process::id()));
    // A directory cannot be opened as a database, with or without redb compiled in.
    let database = std::env::temp_dir().to_string_lossy().replace('\\', "/");
    std::fs::write(&path, format!("store_backend = {{ redb = {database:?} }}")).unwrap();
    let mut args = empty_args();
    args.listen = vec![format!("mqtt://{address}")];
    args.config = Some(path.clone());
    let result = run(&args).await;
    std::fs::remove_file(path).unwrap();
    assert!(
        matches!(result, Err(crate::error::CliError::BrokerStartup(_))),
        "{result:?}"
    );
}

#[tokio::test]
async fn shutdown_reports_a_listener_task_failure() {
    let shared = mqtt_broker::default_shared(mqtt_broker::BrokerConfig {
        allow_insecure_listener: true,
        ..mqtt_broker::BrokerConfig::default()
    })
    .unwrap();
    let failing = tokio::spawn(async { Err(mqtt_broker::BrokerError::UnsafeListener) });

    let error = super::stop_listeners(vec![failing], &shared)
        .await
        .expect_err("a failed accept task must be reported");

    let crate::error::CliError::General(message) = error else {
        panic!("expected a general listener error, got {error:?}");
    };
    assert!(
        message.to_lowercase().contains("listen"),
        "listener failure text expected, got {message}"
    );
}

#[tokio::test]
async fn shutdown_stops_healthy_listeners_and_returns_ok() -> Result<(), Box<dyn std::error::Error>>
{
    let shared = mqtt_broker::default_shared(mqtt_broker::BrokerConfig {
        allow_insecure_listener: true,
        ..mqtt_broker::BrokerConfig::default()
    })?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let task = tokio::spawn(mqtt_broker::accept_loop(listener, shared.clone()));

    super::stop_listeners(vec![task], &shared).await?;

    Ok(())
}

#[test]
fn ops_token_and_tls_cli_flags_override_toml() {
    let cli = crate::Cli::try_parse_from([
        "mqtt",
        "broker",
        "--ops-auth-token-file",
        "cli-token",
        "--ops-tls-cert",
        "cli-ops.crt",
        "--ops-tls-key",
        "cli-ops.key",
    ])
    .unwrap();
    let crate::Command::Broker(args) = cli.command else {
        panic!("expected broker command");
    };
    let mut config = BrokerConfig {
        ops_auth_token_file: Some("toml-token".into()),
        ops_tls_cert: Some("toml-ops.crt".into()),
        ops_tls_key: Some("toml-ops.key".into()),
        ..BrokerConfig::default()
    };
    apply_cli_overrides(&mut config, &args);
    assert_eq!(config.ops_auth_token_file.as_deref(), Some("cli-token"));
    assert_eq!(config.ops_tls_cert.as_deref(), Some("cli-ops.crt"));
    assert_eq!(config.ops_tls_key.as_deref(), Some("cli-ops.key"));
    assert!(validate_security_mode(&config, false).is_ok());
}

#[test]
fn production_requires_token_and_tls_for_non_loopback_ops() {
    let base = BrokerConfig {
        listeners: vec!["mqtt://127.0.0.1:1883".into()],
        require_auth: true,
        auth_file: Some("users.json".into()),
        acl_file: Some("acl.json".into()),
        ops_listen: Some("0.0.0.0:9090".parse().unwrap()),
        ..BrokerConfig::default()
    };
    assert!(validate_security_mode(&base, true).is_err());
    let mut token_only = base.clone();
    token_only.ops_auth_token_file = Some("ops-token".into());
    assert!(validate_security_mode(&token_only, true).is_err());
    let mut token_tls = token_only;
    token_tls.ops_tls_cert = Some("ops.crt".into());
    token_tls.ops_tls_key = Some("ops.key".into());
    assert!(validate_security_mode(&token_tls, true).is_ok());
    let mut loopback = base;
    loopback.ops_listen = Some("127.0.0.1:9090".parse().unwrap());
    assert!(validate_security_mode(&loopback, true).is_ok());
}

#[test]
fn otlp_toml_defaults_and_validation_are_loaded() {
    let path = std::env::temp_dir().join(format!("mqtt-cli-otlp-{}.toml", std::process::id()));
    std::fs::write(
        &path,
        "listeners = [\"mqtt://127.0.0.1:1883\"]\n\n[otlp]\nendpoint = \"http://127.0.0.1:4318\"\n",
    )
    .unwrap();
    let config = super::load_base_config(&Some(path.clone())).unwrap();
    let otlp = config.otlp.as_ref().expect("otlp config");
    assert_eq!(otlp.service_name, "mqtt-rs");
    assert!(otlp.metrics && otlp.logs && otlp.traces);
    assert_eq!(otlp.export_interval, std::time::Duration::from_secs(10));
    assert_eq!(otlp.timeout, std::time::Duration::from_secs(10));
    assert!(config.validate().is_ok());

    std::fs::write(
        &path,
        "listeners = [\"mqtt://127.0.0.1:1883\"]\n\n[otlp]\nendpoint = \"ftp://127.0.0.1:4318\"\n",
    )
    .unwrap();
    let invalid = super::load_base_config(&Some(path.clone())).unwrap();
    assert!(invalid.validate().is_err());
    let _ = std::fs::remove_file(path);
}
