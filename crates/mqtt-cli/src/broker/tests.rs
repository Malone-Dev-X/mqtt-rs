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
        topic_alias_max: None,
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
fn topic_alias_max_cli_overrides_toml_and_rejects_overflow() {
    let mut config = BrokerConfig {
        topic_alias_max: 5,
        ..BrokerConfig::default()
    };
    apply_cli_overrides(&mut config, &empty_args());
    assert_eq!(config.topic_alias_max, 5);

    let cli = crate::Cli::try_parse_from(["mqtt", "broker", "--topic-alias-max", "9"]).unwrap();
    let crate::Command::Broker(args) = cli.command else {
        panic!("expected broker command");
    };
    apply_cli_overrides(&mut config, &args);
    assert_eq!(config.topic_alias_max, 9);

    let cli = crate::Cli::try_parse_from(["mqtt", "broker", "--topic-alias-max", "0"]).unwrap();
    let crate::Command::Broker(args) = cli.command else {
        panic!("expected broker command");
    };
    apply_cli_overrides(&mut config, &args);
    assert_eq!(config.topic_alias_max, 0);

    let err = crate::Cli::try_parse_from(["mqtt", "broker", "--topic-alias-max", "65536"])
        .expect_err("out-of-range topic alias maximum must be rejected");
    assert_eq!(err.exit_code(), 2);
}

#[test]
fn unknown_broker_toml_fields_are_rejected_before_bind() {
    let path = std::env::temp_dir().join(format!(
        "mqtt-cli-unknown-config-{}.toml",
        std::process::id()
    ));
    for body in [
        "listeners = [\"mqtt://127.0.0.1:1883\"]\nmax_client = 10\n",
        "listeners = [\"mqtt://127.0.0.1:1883\"]\n\n[listener_security.\"mqtt://127.0.0.1:1883\"]\nrequire_auth = true\nauth_fiel = \"users.json\"\n",
        "listeners = [\"mqtt://127.0.0.1:1883\"]\n\n[otlp]\nendpoint = \"http://127.0.0.1:4318\"\nunexpected = true\n",
    ] {
        std::fs::write(&path, body).unwrap();
        assert!(
            super::load_base_config(&Some(path.clone())).is_err(),
            "unknown TOML field accepted: {body}"
        );
    }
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
    let entry = mqtt_broker::new_auth_entry("alice", "secret", mqtt_broker::AUTH_HASH_ITERATIONS);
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

fn temp_dir(label: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!(
        "mqtt-cli-broker-test-{label}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&path);
    std::fs::create_dir_all(&path).unwrap();
    path
}

fn toml_path(path: &std::path::Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

#[test]
fn security_dependency_paths_collects_global_listener_and_blank_entries() {
    let listener = "mqtt://127.0.0.1:1883";
    let mut config = BrokerConfig {
        listeners: vec![listener.into()],
        auth_file: Some("auth.json".into()),
        acl_file: Some("acl.json".into()),
        tls_cert: Some("cert.pem".into()),
        tls_key: Some("key.pem".into()),
        tls_client_ca: Some("ca.pem".into()),
        ..BrokerConfig::default()
    };
    config.listener_security.insert(
        listener.into(),
        mqtt_broker::ListenerSecurityConfig {
            require_auth: Some(true),
            auth_file: Some("listener-auth.json".into()),
            tls_cert: Some("listener-cert.pem".into()),
            tls_key: Some("listener-key.pem".into()),
            tls_client_ca: Some("listener-ca.pem".into()),
        },
    );
    assert_eq!(
        super::security_dependency_paths(&config),
        vec![
            "auth.json",
            "acl.json",
            "cert.pem",
            "key.pem",
            "ca.pem",
            "listener-auth.json",
            "listener-cert.pem",
            "listener-key.pem",
            "listener-ca.pem",
        ]
    );
    let blank = BrokerConfig {
        auth_file: Some("  ".into()),
        acl_file: Some(String::new()),
        ..BrokerConfig::default()
    };
    assert!(super::security_dependency_paths(&blank).is_empty());
}

#[test]
fn reload_snapshot_tracks_config_cli_and_referenced_dependency_content() {
    let dir = temp_dir("reload-snapshot");
    let listener = "mqtt://127.0.0.1:1883";
    let config_path = dir.join("broker.toml");
    let auth = dir.join("cli-auth.json");
    let acl = dir.join("acl.json");
    let listener_auth = dir.join("listener-auth.json");
    let initial_missing = dir.join("initial-cert.pem");
    std::fs::write(&auth, "cli-auth-a").unwrap();
    std::fs::write(&acl, "acl-a").unwrap();
    std::fs::write(&listener_auth, "listener-auth-a").unwrap();
    std::fs::write(
        &config_path,
        format!(
            "listeners = [\"{listener}\"]\nacl_file = \"{}\"\nrequire_auth = true\n\n[listener_security.\"{listener}\"]\nrequire_auth = true\nauth_file = \"{}\"\n",
            toml_path(&acl),
            toml_path(&listener_auth)
        ),
    )
    .unwrap();
    let mut args = empty_args();
    args.config = Some(config_path.clone());
    args.auth_file = Some(auth.clone());
    let initial_config = BrokerConfig {
        listeners: vec![listener.into()],
        tls_cert: Some(toml_path(&initial_missing)),
        ..BrokerConfig::default()
    };
    let snapshot = super::reload_snapshot(&args, &initial_config);
    assert_eq!(snapshot.config, Some(std::fs::read(&config_path).unwrap()));
    let auth_dep = auth.to_string_lossy().into_owned();
    let acl_dep = toml_path(&acl);
    let listener_auth_dep = toml_path(&listener_auth);
    let initial_missing_dep = toml_path(&initial_missing);
    let find = |snapshot: &super::ReloadSnapshot, path: &str| {
        snapshot
            .dependencies
            .iter()
            .find(|(dependency, _)| dependency == path)
            .cloned()
    };
    assert_eq!(
        find(&snapshot, &auth_dep),
        Some((auth_dep.clone(), Some(b"cli-auth-a".to_vec())))
    );
    assert_eq!(
        find(&snapshot, &acl_dep),
        Some((acl_dep.clone(), Some(b"acl-a".to_vec())))
    );
    assert_eq!(
        find(&snapshot, &listener_auth_dep),
        Some((listener_auth_dep.clone(), Some(b"listener-auth-a".to_vec())))
    );
    assert_eq!(
        find(&snapshot, &initial_missing_dep),
        Some((initial_missing_dep.clone(), None))
    );

    std::fs::write(&auth, "cli-auth-b").unwrap();
    let changed = super::reload_snapshot(&args, &initial_config);
    assert_ne!(snapshot, changed);
    assert_eq!(
        find(&changed, &auth_dep),
        Some((auth_dep.clone(), Some(b"cli-auth-b".to_vec())))
    );

    std::fs::write(&config_path, [0xff, 0xfe]).unwrap();
    let non_utf8 = super::reload_snapshot(&args, &initial_config);
    assert_eq!(non_utf8.config, Some(vec![0xff, 0xfe]));
    assert_eq!(find(&non_utf8, &auth_dep), None);
    assert!(find(&non_utf8, &initial_missing_dep).is_some());

    std::fs::write(&config_path, "{not valid toml").unwrap();
    let invalid_toml = super::reload_snapshot(&args, &initial_config);
    assert_eq!(invalid_toml.config, Some(b"{not valid toml".to_vec()));
    assert_eq!(find(&invalid_toml, &listener_auth_dep), None);

    std::fs::write(&config_path, format!("listeners = [\"{listener}\"]\n")).unwrap();
    let cli_only = super::reload_snapshot(&args, &initial_config);
    assert_eq!(
        find(&cli_only, &auth_dep),
        Some((auth_dep.clone(), Some(b"cli-auth-b".to_vec())))
    );
    assert_eq!(find(&cli_only, &listener_auth_dep), None);

    std::fs::remove_file(&config_path).unwrap();
    let missing_config = super::reload_snapshot(&args, &initial_config);
    assert_eq!(missing_config.config, None);
    assert_eq!(find(&missing_config, &auth_dep), None);
    assert!(find(&missing_config, &initial_missing_dep).is_some());

    args.config = None;
    let no_config = super::reload_snapshot(&args, &initial_config);
    assert_eq!(no_config.config, None);
    assert!(find(&no_config, &initial_missing_dep).is_some());
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn reload_once_applies_valid_updates_and_rejects_unreadable_invalid_or_unsafe_config() {
    let dir = temp_dir("reload-once");
    let listener = "mqtt://127.0.0.1:1883";
    let auth = dir.join("auth.json");
    let acl = dir.join("acl.json");
    let config_path = dir.join("broker.toml");
    let entry = mqtt_broker::new_auth_entry("alice", "secret", mqtt_broker::AUTH_HASH_ITERATIONS);
    std::fs::write(&auth, format!("{{\"users\":[{entry}]}}")).unwrap();
    std::fs::write(
        &acl,
        r##"{"principals":[{"principal":"alice","publish":["#"],"subscribe":["#"]}]}"##,
    )
    .unwrap();
    let valid_toml = format!(
        "listeners = [\"{listener}\"]\nauth_file = \"{}\"\nacl_file = \"{}\"\nrequire_auth = true\n",
        toml_path(&auth),
        toml_path(&acl)
    );
    std::fs::write(&config_path, &valid_toml).unwrap();
    let config = BrokerConfig {
        listeners: vec![listener.into()],
        auth_file: Some(toml_path(&auth)),
        acl_file: Some(toml_path(&acl)),
        require_auth: true,
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    };
    let shared = mqtt_broker::default_shared(config.clone()).unwrap();
    let mut args = empty_args();
    args.config = Some(config_path.clone());
    assert!(super::reload_once(&args, &shared, &config));

    let canonical = BrokerArgs {
        config: None,
        auth_file: Some(auth.clone()),
        acl_file: Some(acl.clone()),
        ..empty_args()
    };
    assert!(super::reload_once(&canonical, &shared, &config));

    let mut mismatched = config.clone();
    mismatched.listeners = vec!["mqtt://127.0.0.1:1884".into()];
    assert!(!super::reload_once(&canonical, &shared, &mismatched));

    std::fs::write(&config_path, format!("{valid_toml}max_clients = 1\n")).unwrap();
    assert!(!super::reload_once(&args, &shared, &config));
    std::fs::write(&config_path, format!("{valid_toml}topic_alias_max = 7\n")).unwrap();
    assert!(!super::reload_once(&args, &shared, &config));
    std::fs::write(&config_path, &valid_toml).unwrap();
    assert!(super::reload_once(&args, &shared, &config));

    std::fs::remove_file(&config_path).unwrap();
    assert!(!super::reload_once(&args, &shared, &config));

    std::fs::write(&config_path, [0xff, 0xfe]).unwrap();
    assert!(!super::reload_once(&args, &shared, &config));

    std::fs::write(&config_path, "{invalid toml").unwrap();
    assert!(!super::reload_once(&args, &shared, &config));

    std::fs::write(
        &config_path,
        format!("listeners = [\"{listener}\"]\nmax_clients = 0\n"),
    )
    .unwrap();
    assert!(!super::reload_once(&args, &shared, &config));

    std::fs::write(
        &config_path,
        format!(
            "listeners = [\"mqtt://0.0.0.0:1883\"]\nauth_file = \"{}\"\nacl_file = \"{}\"\n",
            toml_path(&auth),
            toml_path(&acl)
        ),
    )
    .unwrap();
    let mut production = args.clone();
    production.production = true;
    assert!(!super::reload_once(&production, &shared, &config));
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn invalid_runtime_ops_material_fails_before_binding() {
    let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = occupied.local_addr().unwrap();
    let dir = temp_dir("ops-runtime");
    let base_args = || {
        let mut args = empty_args();
        args.listen = vec![format!("mqtt://{address}")];
        args.ops_listen = Some("127.0.0.1:0".parse().unwrap());
        args
    };

    let mut args = base_args();
    args.ops_auth_token_file = Some(dir.join("missing-token"));
    let result = run(&args).await;
    assert!(
        matches!(
            result,
            Err(crate::error::CliError::BrokerStartup(
                mqtt_broker::BrokerError::Ops(_)
            ))
        ),
        "{result:?}"
    );

    let blank_token = dir.join("blank-token");
    std::fs::write(&blank_token, " \n\t").unwrap();
    let mut args = base_args();
    args.ops_auth_token_file = Some(blank_token);
    let result = run(&args).await;
    assert!(
        matches!(
            result,
            Err(crate::error::CliError::BrokerStartup(
                mqtt_broker::BrokerError::Ops(_)
            ))
        ),
        "{result:?}"
    );

    let token = dir.join("ops-token");
    let bad_cert = dir.join("bad-cert.pem");
    let bad_key = dir.join("bad-key.pem");
    std::fs::write(&token, "ops-secret\n").unwrap();
    std::fs::write(&bad_cert, "not a certificate").unwrap();
    std::fs::write(&bad_key, "not a key").unwrap();
    let mut args = base_args();
    args.ops_auth_token_file = Some(token);
    args.ops_tls_cert = Some(bad_cert);
    args.ops_tls_key = Some(bad_key);
    let result = run(&args).await;
    assert!(
        matches!(
            result,
            Err(crate::error::CliError::BrokerStartup(
                mqtt_broker::BrokerError::Ops(_)
            ))
        ),
        "{result:?}"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn tls_material_validates_paths_and_reads_pem_files() {
    let dir = temp_dir("tls-material");
    let missing = super::listeners::TlsMaterial::default();
    assert!(matches!(
        missing.listener_config(),
        Err(crate::error::CliError::Usage(_))
    ));

    let cert = dir.join("cert.pem");
    let key = dir.join("key.pem");
    let ca = dir.join("ca.pem");
    std::fs::write(&cert, "CERT").unwrap();
    std::fs::write(&key, "KEY").unwrap();
    std::fs::write(&ca, "CA").unwrap();
    let cert_only = super::listeners::TlsMaterial {
        cert: Some(toml_path(&cert)),
        key: None,
        client_ca: None,
    };
    assert!(matches!(
        cert_only.listener_config(),
        Err(crate::error::CliError::Usage(_))
    ));

    let valid = super::listeners::TlsMaterial {
        cert: Some(toml_path(&cert)),
        key: Some(toml_path(&key)),
        client_ca: None,
    };
    let config = valid.listener_config().unwrap();
    assert_eq!(config.cert_pem, Some(b"CERT".to_vec()));
    assert_eq!(config.key_pem, Some(b"KEY".to_vec()));
    assert_eq!(config.client_ca_pem, None);

    let with_ca = super::listeners::TlsMaterial {
        cert: Some(toml_path(&cert)),
        key: Some(toml_path(&key)),
        client_ca: Some(toml_path(&ca)),
    };
    let config = with_ca.listener_config().unwrap();
    assert_eq!(config.client_ca_pem, Some(b"CA".to_vec()));

    let unreadable = super::listeners::TlsMaterial {
        cert: Some(toml_path(&dir.join("missing.pem"))),
        key: Some(toml_path(&key)),
        client_ca: None,
    };
    assert!(matches!(
        unreadable.listener_config(),
        Err(crate::error::CliError::Connect(_))
    ));
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn reload_loop_without_targets_returns_immediately() {
    let shared = mqtt_broker::default_shared(BrokerConfig {
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    })
    .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_millis(100),
        super::reload_config_loop(empty_args(), shared, BrokerConfig::default()),
    )
    .await
    .expect("reload loop should return when there is no config or dependency to watch");
}
