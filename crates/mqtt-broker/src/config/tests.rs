#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;

#[test]
fn default_ops_listen_is_disabled() {
    assert_eq!(BrokerConfig::default().ops_listen, None);
}

#[test]
fn default_config_is_not_production_safe() {
    // Default require_auth=false (allow-all) is unsafe for production (ADR-0015 operations guard).
    assert!(!BrokerConfig::default().is_production_safe());
}

#[test]
fn default_listener_is_loopback() {
    // The library default is loopback; no public plaintext listener is exposed.
    let c = BrokerConfig::default();
    assert_eq!(c.listeners, vec!["mqtt://127.0.0.1:1883".to_string()]);
    assert!(!c.has_external_plaintext_listener());
}

#[test]
fn has_external_plaintext_listener_tiers_warning() {
    // CLI severity: public plaintext listeners warrant warnings; loopback/TLS do not.
    let c = BrokerConfig::default();
    // Default listener (127.0.0.1, no TLS) → loopback → no public exposure → note.
    assert!(!c.has_external_plaintext_listener());

    let mut c = c.clone();
    c.listeners = vec!["mqtt://0.0.0.0:1883".into()];
    // Public plaintext → warning.
    assert!(c.has_external_plaintext_listener());
    // TLS material does not make a separate public plaintext listener safe.
    c.tls_cert = Some("cert".into());
    c.tls_key = Some("key".into());
    assert!(c.has_external_plaintext_listener());

    c.listeners = vec!["mqtts://0.0.0.0:8883".into()];
    assert!(!c.has_external_plaintext_listener());
}

#[test]
fn production_guard_requires_auth_and_acl_sources() {
    let mut c = loopback_config();
    assert!(c.is_production_safe());

    c.auth_file = None;
    assert!(!c.is_production_safe());
    c.auth_file = Some("users.json".into());
    c.acl_file = None;
    assert!(!c.is_production_safe());
}

#[test]
fn production_guard_rejects_empty_listener_set() {
    let mut c = loopback_config();
    c.listeners.clear();

    assert!(!c.is_production_safe());
}

#[test]
fn production_guard_allows_loopback_plaintext_with_auth_and_acl() {
    let c = loopback_config();

    assert!(c.is_production_safe());
}

#[test]
fn production_guard_rejects_external_plaintext() {
    let mut c = loopback_config();
    c.listeners = vec!["mqtt://0.0.0.0:1883".into()];
    assert!(!c.is_production_safe());
}

#[test]
fn production_guard_allows_external_tls_with_auth_and_acl() {
    let mut c = loopback_config();
    c.listeners = vec!["mqtts://0.0.0.0:8883".into()];
    c.tls_cert = Some("/path/cert".into());
    c.tls_key = Some("/path/key".into());

    assert!(c.is_production_safe());
}

#[test]
fn production_guard_rejects_mixed_external_plaintext_and_tls() {
    let mut c = loopback_config();
    c.listeners = vec!["mqtt://0.0.0.0:1883".into(), "mqtts://0.0.0.0:8883".into()];
    c.tls_cert = Some("/path/cert".into());
    c.tls_key = Some("/path/key".into());

    assert!(c.has_external_plaintext_listener());
    assert!(!c.is_production_safe());
}

#[test]
fn default_config_validates() {
    assert!(BrokerConfig::default().validate().is_ok());
}

#[test]
fn listener_security_requires_a_configured_listener_and_tls_pair() {
    let mut config = BrokerConfig {
        listeners: vec!["mqtts://127.0.0.1:8883".into()],
        ..BrokerConfig::default()
    };
    config.listener_security.insert(
        "mqtts://127.0.0.1:8883".into(),
        ListenerSecurityConfig {
            tls_cert: Some("listener.crt".into()),
            tls_key: None,
            ..ListenerSecurityConfig::default()
        },
    );
    assert_eq!(config.validate(), Err(BrokerConfigError::TlsMaterialPair));

    config.listener_security.clear();
    config.listener_security.insert(
        "mqtts://127.0.0.1:9999".into(),
        ListenerSecurityConfig::default(),
    );
    assert!(matches!(
        config.validate(),
        Err(BrokerConfigError::UnknownListenerOverride(_))
    ));
}

#[test]
fn validate_reports_the_invalid_field() {
    let c = BrokerConfig {
        outbound_queue: 0,
        ..BrokerConfig::default()
    };

    let error = c.validate().unwrap_err();

    assert_eq!(error.field(), "outbound_queue");
    assert!(error.to_string().contains("outbound_queue"));
}

#[test]
fn default_max_packet_size_is_one_mib() {
    assert_eq!(
        BrokerConfig::default().max_packet_size,
        mqtt_proto::DEFAULT_MAX_PACKET_SIZE
    );
    assert_eq!(BrokerConfig::default().max_packet_size, 1_048_576);
}

#[test]
fn zero_max_packet_size_is_rejected() {
    let c = BrokerConfig {
        max_packet_size: 0,
        ..BrokerConfig::default()
    };
    assert_eq!(c.validate(), Err(BrokerConfigError::MaxPacketSize));
    assert_eq!(BrokerConfigError::MaxPacketSize.field(), "max_packet_size");
}

#[test]
fn zero_expiry_sweep_interval_is_rejected() {
    // A zero interval panics inside tokio::time::interval, so it must fail here.
    let c = BrokerConfig {
        expiry_sweep_interval: std::time::Duration::ZERO,
        ..BrokerConfig::default()
    };

    assert_eq!(c.validate(), Err(BrokerConfigError::ExpirySweepInterval));
}

fn loopback_config() -> BrokerConfig {
    BrokerConfig {
        listeners: vec!["mqtt://127.0.0.1:1883".into()],
        require_auth: true,
        auth_file: Some("users.json".into()),
        acl_file: Some("acl.json".into()),
        ..BrokerConfig::default()
    }
}

#[test]
fn ops_fields_default_to_disabled_and_validate_pairs() {
    let config = BrokerConfig::default();
    assert_eq!(config.ops_auth_token_file, None);
    assert_eq!(config.ops_tls_cert, None);
    assert_eq!(config.ops_tls_key, None);
    assert!(config.otlp.is_none());

    let cert_only = BrokerConfig {
        ops_tls_cert: Some("ops.crt".into()),
        ..BrokerConfig::default()
    };
    assert_eq!(
        cert_only.validate(),
        Err(BrokerConfigError::OpsTlsMaterialPair)
    );
    let blank_token = BrokerConfig {
        ops_auth_token_file: Some("   ".into()),
        ..BrokerConfig::default()
    };
    assert_eq!(
        blank_token.validate(),
        Err(BrokerConfigError::OpsAuthTokenFile)
    );
    let paired = BrokerConfig {
        ops_tls_cert: Some("ops.crt".into()),
        ops_tls_key: Some("ops.key".into()),
        ..BrokerConfig::default()
    };
    assert!(paired.validate().is_ok());
}

#[test]
fn production_guard_requires_token_and_tls_for_non_loopback_ops() {
    let mut config = loopback_config();
    config.ops_listen = Some("0.0.0.0:9090".parse().unwrap());
    assert!(!config.is_production_safe());

    config.ops_auth_token_file = Some("ops-token".into());
    assert!(!config.is_production_safe());

    config.ops_tls_cert = Some("ops.crt".into());
    config.ops_tls_key = Some("ops.key".into());
    assert!(config.is_production_safe());

    config.ops_listen = Some("127.0.0.1:9090".parse().unwrap());
    config.ops_tls_cert = None;
    config.ops_tls_key = None;
    assert!(config.is_production_safe());

    config.ops_auth_token_file = None;
    assert!(config.is_production_safe());
}

#[test]
fn unknown_broker_config_fields_are_rejected() {
    for body in [
        r#"{"max_client": 10}"#,
        r#"{"topic_alias_maxx": 1}"#,
        r#"{"listeners":["mqtt://127.0.0.1:1883"],"unexpected":true}"#,
        r#"{"listeners":["mqtt://127.0.0.1:1883"],"listener_security":{"mqtt://127.0.0.1:1883":{"require_auth":true,"auth_fiel":"users.json"}}}"#,
    ] {
        assert!(
            serde_json::from_str::<BrokerConfig>(body).is_err(),
            "unknown field was accepted: {body}"
        );
    }
    let valid = r#"{
        "listeners": ["mqtt://127.0.0.1:1883"],
        "max_clients": 10,
        "topic_alias_max": 4,
        "listener_security": {
            "mqtt://127.0.0.1:1883": {
                "require_auth": true,
                "auth_file": "users.json",
                "tls_cert": "server.crt",
                "tls_key": "server.key",
                "tls_client_ca": "ca.crt"
            }
        },
        "otlp": {"endpoint": "http://127.0.0.1:4318"}
    }"#;
    let config: BrokerConfig = serde_json::from_str(valid).unwrap();
    assert_eq!(config.max_clients, 10);
    assert_eq!(config.topic_alias_max, 4);
    assert!(config.validate().is_ok());
}

#[test]
fn reload_policy_ignores_only_security_policy_fields() {
    let base = BrokerConfig::default();
    let mut candidate = base.clone();
    candidate.tls_cert = Some("server.crt".into());
    candidate.tls_key = Some("server.key".into());
    candidate.tls_client_ca = Some("client-ca.crt".into());
    candidate.require_auth = true;
    candidate.auth_file = Some("users.json".into());
    candidate.acl_file = Some("acl.json".into());
    candidate.listener_security.insert(
        "mqtt://127.0.0.1:1883".into(),
        ListenerSecurityConfig {
            require_auth: Some(true),
            auth_file: Some("edge-users.json".into()),
            tls_cert: Some("edge.crt".into()),
            tls_key: Some("edge.key".into()),
            tls_client_ca: Some("edge-ca.crt".into()),
        },
    );
    assert!(base.fixed_reload_settings_match(&candidate));
}

fn assert_fixed_change_rejected(mutate: impl FnOnce(&mut BrokerConfig)) {
    let base = BrokerConfig::default();
    let mut candidate = base.clone();
    mutate(&mut candidate);
    assert!(!base.fixed_reload_settings_match(&candidate));
}

#[test]
fn reload_policy_rejects_changes_to_all_startup_only_fields() {
    assert_fixed_change_rejected(|config| {
        config.listeners.push("mqtt://127.0.0.1:1884".into());
    });
    assert_fixed_change_rejected(|config| config.max_clients += 1);
    assert_fixed_change_rejected(|config| config.max_pending_connections += 1);
    assert_fixed_change_rejected(|config| config.outbound_queue += 1);
    assert_fixed_change_rejected(|config| config.max_outbound_entries += 1);
    assert_fixed_change_rejected(|config| config.outbound_queue_max_bytes += 1);
    assert_fixed_change_rejected(|config| config.offline_queue_max_entries += 1);
    assert_fixed_change_rejected(|config| config.offline_queue_max_bytes += 1);
    assert_fixed_change_rejected(|config| config.will_outbox_max_entries += 1);
    assert_fixed_change_rejected(|config| config.will_outbox_max_bytes += 1);
    assert_fixed_change_rejected(|config| config.retained_max_entries += 1);
    assert_fixed_change_rejected(|config| config.retained_max_bytes += 1);
    assert_fixed_change_rejected(|config| config.overflow_policy = OverflowPolicy::DropNew);
    assert_fixed_change_rejected(|config| config.connect_timeout = Duration::from_secs(11));
    assert_fixed_change_rejected(|config| config.max_packet_size += 1);
    assert_fixed_change_rejected(|config| config.receive_maximum += 1);
    assert_fixed_change_rejected(|config| config.topic_alias_max += 1);
    assert_fixed_change_rejected(|config| config.max_subscriptions += 1);
    assert_fixed_change_rejected(|config| config.expiry_sweep_interval = Duration::from_secs(31));
    assert_fixed_change_rejected(|config| config.worker_threads += 1);
    assert_fixed_change_rejected(|config| {
        config.store_backend = StoreBackend::Redb("data.redb".into());
    });
    assert_fixed_change_rejected(|config| config.publish_rate_limit_per_conn = Some(1));
    assert_fixed_change_rejected(|config| config.publish_rate_limit_global = Some(1));
    assert_fixed_change_rejected(|config| {
        config.ops_listen = Some("127.0.0.1:9090".parse().unwrap())
    });
    assert_fixed_change_rejected(|config| config.ops_auth_token_file = Some("token".into()));
    assert_fixed_change_rejected(|config| config.ops_tls_cert = Some("ops.crt".into()));
    assert_fixed_change_rejected(|config| config.ops_tls_key = Some("ops.key".into()));
    assert_fixed_change_rejected(|config| config.otlp = Some(OtlpConfig::default()));
    assert_fixed_change_rejected(|config| config.allow_insecure_listener = true);
}

#[test]
fn reload_policy_compares_every_otlp_field() {
    let base_otlp = OtlpConfig {
        endpoint: "http://127.0.0.1:4318".into(),
        headers: std::collections::BTreeMap::from([("authorization".into(), "token".into())]),
        tls_ca: Some("ca.pem".into()),
        ..OtlpConfig::default()
    };
    let base = BrokerConfig {
        otlp: Some(base_otlp.clone()),
        ..BrokerConfig::default()
    };
    for changed in [
        OtlpConfig {
            endpoint: "http://127.0.0.1:4319".into(),
            ..base_otlp.clone()
        },
        OtlpConfig {
            service_name: "other".into(),
            ..base_otlp.clone()
        },
        OtlpConfig {
            metrics: false,
            ..base_otlp.clone()
        },
        OtlpConfig {
            logs: false,
            ..base_otlp.clone()
        },
        OtlpConfig {
            traces: false,
            ..base_otlp.clone()
        },
        OtlpConfig {
            export_interval: Duration::from_secs(11),
            ..base_otlp.clone()
        },
        OtlpConfig {
            timeout: Duration::from_secs(11),
            ..base_otlp.clone()
        },
        OtlpConfig {
            headers: std::collections::BTreeMap::from([("other".into(), "token".into())]),
            ..base_otlp.clone()
        },
        OtlpConfig {
            tls_ca: None,
            ..base_otlp.clone()
        },
    ] {
        let candidate = BrokerConfig {
            otlp: Some(changed),
            ..base.clone()
        };
        assert!(!base.fixed_reload_settings_match(&candidate));
    }
}

#[test]
fn otlp_config_validates_endpoint_signals_timing_headers_and_ca() {
    let valid = OtlpConfig {
        endpoint: "http://127.0.0.1:4318".into(),
        headers: std::collections::BTreeMap::from([(
            "authorization".into(),
            "Bearer secret".into(),
        )]),
        ..OtlpConfig::default()
    };
    assert!(valid.validate().is_ok());
    assert!(!format!("{valid:?}").contains("secret"));
    assert!(format!("{valid:?}").contains("authorization"));
    let credentialed = OtlpConfig {
        endpoint: "http://alice:super-secret@127.0.0.1:4318/path?token=hidden".into(),
        ..OtlpConfig::default()
    };
    let debug = format!("{credentialed:?}");
    assert!(!debug.contains("super-secret"));
    assert!(!debug.contains("alice"));
    assert!(!debug.contains("hidden"));
    assert!(debug.contains("127.0.0.1:4318"));

    for endpoint in [
        "",
        "not a url",
        "ftp://127.0.0.1:4318",
        "http://user:pass@127.0.0.1:4318",
        "http://127.0.0.1:4318?x=1",
        "http://127.0.0.1:4318#frag",
    ] {
        let config = OtlpConfig {
            endpoint: endpoint.into(),
            ..OtlpConfig::default()
        };
        assert_eq!(
            config.validate(),
            Err(BrokerConfigError::OtlpEndpoint),
            "{endpoint}"
        );
    }
    let no_signals = OtlpConfig {
        endpoint: "http://127.0.0.1:4318".into(),
        metrics: false,
        logs: false,
        traces: false,
        ..OtlpConfig::default()
    };
    assert_eq!(no_signals.validate(), Err(BrokerConfigError::OtlpNoSignals));
    let zero_interval = OtlpConfig {
        endpoint: "http://127.0.0.1:4318".into(),
        export_interval: Duration::ZERO,
        ..OtlpConfig::default()
    };
    assert_eq!(
        zero_interval.validate(),
        Err(BrokerConfigError::OtlpExportInterval)
    );
    let zero_timeout = OtlpConfig {
        endpoint: "http://127.0.0.1:4318".into(),
        timeout: Duration::ZERO,
        ..OtlpConfig::default()
    };
    assert_eq!(zero_timeout.validate(), Err(BrokerConfigError::OtlpTimeout));
    for (name, value) in [
        ("authorization", "bad\r\nheader"),
        ("bad header", "value"),
        ("content-length", "3"),
        ("", "value"),
    ] {
        let config = OtlpConfig {
            endpoint: "http://127.0.0.1:4318".into(),
            headers: std::collections::BTreeMap::from([(name.into(), value.into())]),
            ..OtlpConfig::default()
        };
        assert_eq!(
            config.validate(),
            Err(BrokerConfigError::OtlpHeader),
            "{name}"
        );
    }
    let missing_ca = OtlpConfig {
        endpoint: "https://127.0.0.1:4318".into(),
        tls_ca: Some("missing-ca-file.pem".into()),
        ..OtlpConfig::default()
    };
    assert_eq!(missing_ca.validate(), Err(BrokerConfigError::OtlpTlsCa));
    let invalid_ca_path =
        std::env::temp_dir().join(format!("mqtt-broker-invalid-ca-{}.pem", std::process::id()));
    std::fs::write(&invalid_ca_path, "not a certificate").unwrap();
    for endpoint in ["http://127.0.0.1:4318", "https://127.0.0.1:4318"] {
        let invalid_ca = OtlpConfig {
            endpoint: endpoint.into(),
            tls_ca: Some(invalid_ca_path.to_string_lossy().into_owned()),
            ..OtlpConfig::default()
        };
        assert_eq!(invalid_ca.validate(), Err(BrokerConfigError::OtlpTlsCa));
    }
    let _ = std::fs::remove_file(invalid_ca_path);
    let valid_ca_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("mqtt-py")
        .join("tests")
        .join("certs")
        .join("ca.crt");
    for endpoint in ["http://127.0.0.1:4318", "https://127.0.0.1:4318"] {
        let valid_ca = OtlpConfig {
            endpoint: endpoint.into(),
            tls_ca: Some(valid_ca_path.to_string_lossy().into_owned()),
            ..OtlpConfig::default()
        };
        assert!(valid_ca.validate().is_ok());
    }
}
