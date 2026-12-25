#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use super::*;
use crate::config::ProfileSpec;

static NEXT_FILE_ID: AtomicU64 = AtomicU64::new(0);

fn temp_file(contents: &[u8]) -> PathBuf {
    let id = NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!("mqtt-cli-conn-{}-{id}.pem", std::process::id()));
    std::fs::write(&path, contents).unwrap();
    path
}

fn profile(ca: Option<PathBuf>, cert: Option<PathBuf>, key: Option<PathBuf>) -> ProfileSpec {
    ProfileSpec {
        name: "dev".into(),
        uri: "mqtts://profile.example:8883".into(),
        ca,
        cert,
        key,
        username: Some("alice".into()),
    }
}

#[test]
fn profile_fields_apply_and_cli_options_override_per_field() -> Result<(), CliError> {
    let ca = temp_file(b"profile-ca");
    let cert = temp_file(b"profile-cert");
    let key = temp_file(b"profile-key");
    let other_ca = temp_file(b"cli-ca");
    let spec = profile(Some(ca.clone()), Some(cert.clone()), Some(key.clone()));

    let profile_only = ClientConnection::resolve(None, Some(&spec), &ClientOptions::default())?;
    let config = profile_only.client_config("client");
    assert_eq!(config.uri, "mqtts://profile.example:8883");
    assert_eq!(config.username.as_deref(), Some("alice"));
    assert_eq!(
        config.transport_config.ca_pem.as_deref(),
        Some(&b"profile-ca"[..])
    );
    assert_eq!(
        config.transport_config.client_cert_pem.as_deref(),
        Some(&b"profile-cert"[..])
    );
    assert_eq!(
        config.transport_config.client_key_pem.as_deref(),
        Some(&b"profile-key"[..])
    );

    let options = ClientOptions {
        ca: Some(other_ca.clone()),
        cert: None,
        key: None,
        username: Some("bob".into()),
    };
    let override_only = ClientConnection::resolve(None, Some(&spec), &options)?;
    let config = override_only.client_config("client");
    assert_eq!(config.username.as_deref(), Some("bob"));
    assert_eq!(
        config.transport_config.ca_pem.as_deref(),
        Some(&b"cli-ca"[..])
    );
    assert_eq!(
        config.transport_config.client_cert_pem.as_deref(),
        Some(&b"profile-cert"[..])
    );

    for path in [ca, cert, key, other_ca] {
        let _ = std::fs::remove_file(path);
    }
    Ok(())
}

#[test]
fn explicit_uri_overrides_profile_uri_and_userinfo_wins_over_profile_username()
-> Result<(), CliError> {
    let spec = profile(None, None, None);

    let resolved = ClientConnection::resolve(
        Some("mqtts://user:secret@broker.example:8883".into()),
        Some(&spec),
        &ClientOptions::default(),
    )?;
    let config = resolved.client_config("client");
    assert_eq!(config.uri, "mqtts://user:secret@broker.example:8883");
    assert_eq!(
        config.username, None,
        "URI credentials must win over profile username"
    );

    let resolved = ClientConnection::resolve(
        Some("mqtts://broker.example:8883".into()),
        Some(&spec),
        &ClientOptions::default(),
    )?;
    assert_eq!(
        resolved.client_config("client").username.as_deref(),
        Some("alice")
    );

    let options = ClientOptions {
        username: Some("bob".into()),
        ..ClientOptions::default()
    };
    let resolved = ClientConnection::resolve(
        Some("mqtts://alice:secret@broker.example:8883".into()),
        Some(&spec),
        &options,
    )?;
    assert_eq!(
        resolved.client_config("client").username.as_deref(),
        Some("bob"),
        "explicit --username overrides URI credentials as a whole"
    );
    Ok(())
}

#[test]
fn certificate_requires_key_and_missing_material_fails_before_connect() {
    let cert = temp_file(b"cert");
    let options = ClientOptions {
        cert: Some(cert.clone()),
        ..ClientOptions::default()
    };
    let error =
        ClientConnection::resolve(Some("mqtts://broker.example:8883".into()), None, &options)
            .unwrap_err();
    assert!(matches!(error, CliError::Usage(_)));
    assert_eq!(error.exit_code(), crate::exit::USAGE);
    let _ = std::fs::remove_file(cert);

    let missing =
        std::env::temp_dir().join(format!("mqtt-cli-missing-ca-{}.pem", std::process::id()));
    let options = ClientOptions {
        ca: Some(missing),
        ..ClientOptions::default()
    };
    let error =
        ClientConnection::resolve(Some("mqtt://127.0.0.1:1".into()), None, &options).unwrap_err();
    assert!(matches!(error, CliError::General(_)));
    assert_ne!(error.exit_code(), crate::exit::USAGE);
}

#[test]
fn worker_args_forward_resolved_profile_fields() -> Result<(), CliError> {
    let ca = temp_file(b"ca");
    let cert = temp_file(b"cert");
    let key = temp_file(b"key");
    let spec = profile(Some(ca.clone()), Some(cert.clone()), Some(key.clone()));
    let resolved = ClientConnection::resolve(None, Some(&spec), &ClientOptions::default())?;
    let mut command = std::process::Command::new("mqtt");
    resolved.append_worker_args(&mut command);
    let args: Vec<String> = command
        .get_args()
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        args,
        vec![
            "-u",
            "mqtts://profile.example:8883",
            "--ca",
            ca.to_str().unwrap(),
            "--cert",
            cert.to_str().unwrap(),
            "--key",
            key.to_str().unwrap(),
            "--username",
            "alice",
        ]
    );
    for path in [ca, cert, key] {
        let _ = std::fs::remove_file(path);
    }
    Ok(())
}
