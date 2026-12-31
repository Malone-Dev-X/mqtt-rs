//! auth_file parsing and constant-time hashed-credential matching tests.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use mqtt_proto::Properties;
use mqtt_proto::packet::Connect;

use crate::auth::{AuthResult, Authenticator};
use crate::auth_file::load_auth_file;
use crate::auth_hash::{AUTH_HASH_ITERATIONS, new_auth_entry};
use crate::error::{BrokerError, BrokerProtocolError};

fn write_profile(name: &str, json: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join("mqtt-auth-file");
    std::fs::create_dir_all(&dir).unwrap();
    let f = dir.join(format!("{name}-{}.json", std::process::id()));
    std::fs::write(&f, json).unwrap();
    f
}

/// Valid hashed-format auth-file body for two users.
fn users_json() -> String {
    let alice = new_auth_entry("alice", "s1", AUTH_HASH_ITERATIONS);
    let bob = new_auth_entry("bob", "s2", AUTH_HASH_ITERATIONS);
    format!("{{\"users\":[{alice},{bob}]}}")
}

fn connect_with(username: Option<&str>, password: Option<&str>) -> Connect {
    Connect {
        protocol_version: mqtt_proto::ProtocolVersion::V5,
        client_id: "t".into(),
        clean_start: true,
        keep_alive: 60,
        username: username.map(str::to_string),
        password: password.map(|p| p.as_bytes().to_vec().into()),
        will: None,
        props: Properties::new(),
    }
}

/// Every listed user authenticates (proving each entry parsed) and unknown
/// users are rejected.
fn assert_users(profile: &Arc<dyn Authenticator>, users: &[(&str, &str)]) {
    for (user, pass) in users {
        assert!(
            matches!(
                profile.authenticate(&connect_with(Some(user), Some(pass))),
                AuthResult::Allow
            ),
            "user {user} with its password must be allowed"
        );
        assert!(
            matches!(
                profile.authenticate(&connect_with(Some(user), Some("wrong"))),
                AuthResult::Reject
            ),
            "user {user} with a wrong password must be rejected"
        );
    }
    assert!(
        matches!(
            profile.authenticate(&connect_with(Some("mallory"), Some("s1"))),
            AuthResult::Reject
        ),
        "an unknown user must be rejected"
    );
}

#[test]
fn load_auth_file_parses_hashed_users() {
    let f = write_profile("ok", &users_json());
    let profile = load_auth_file(&f).unwrap();
    assert_users(&profile, &[("alice", "s1"), ("bob", "s2")]);
    std::fs::remove_file(&f).ok();
}

#[test]
fn load_auth_file_errors() {
    // Missing path must fail.
    let missing = std::env::temp_dir().join("mqtt-auth-file-missing.json");
    assert!(
        load_auth_file(&missing).is_err(),
        "nonexistent file must error"
    );
    // Invalid JSON must fail.
    let bad = write_profile("bad", "not-json");
    assert!(load_auth_file(&bad).is_err(), "invalid JSON must error");
    std::fs::write(&bad, r#"{"users":[]}"#).unwrap();
    assert!(load_auth_file(&bad).is_err(), "empty users must error");
    std::fs::remove_file(&bad).ok();
}

#[test]
fn authenticate_user_list_hashed() {
    let f = write_profile("auth", &users_json());
    let profile: Arc<dyn Authenticator> = load_auth_file(&f).unwrap();
    assert_users(&profile, &[("alice", "s1"), ("bob", "s2")]);
    // Missing username or password is a reject.
    assert!(matches!(
        profile.authenticate(&connect_with(Some("alice"), None)),
        AuthResult::Reject
    ));
    assert!(matches!(
        profile.authenticate(&connect_with(None, Some("s1"))),
        AuthResult::Reject
    ));
    std::fs::remove_file(&f).ok();
}

#[test]
fn legacy_plaintext_entries_are_rejected() {
    let f = write_profile("legacy", r#"{"users":[{"user":"alice","password":"s1"}]}"#);
    match load_auth_file(&f) {
        Err(BrokerError::Protocol(BrokerProtocolError::AuthFileLegacyPlaintext { .. })) => {
            // expected: a typed legacy-plaintext error.
        }
        Ok(_) => panic!("legacy plaintext entries must be rejected, but they loaded"),
        Err(other) => panic!("legacy plaintext entries must yield a typed error, got {other:?}"),
    }
    std::fs::remove_file(&f).ok();
}

#[test]
fn malformed_entries_are_rejected() {
    // A hash entry missing its hex salt/hash must be rejected.
    let f = write_profile(
        "malformed",
        r#"{"users":[{"user":"alice","salt":"","iterations":100000,"hash":""}]}"#,
    );
    match load_auth_file(&f) {
        Err(BrokerError::Protocol(BrokerProtocolError::AuthFileMalformedEntry { .. })) => {}
        Ok(_) => panic!("malformed entries must be rejected, but they loaded"),
        Err(other) => panic!("malformed entries must yield a typed error, got {other:?}"),
    }
    std::fs::remove_file(&f).ok();

    let mut zero_entry = new_auth_entry("alice", "s1", 1);
    zero_entry["iterations"] = 0.into();
    let zero_iterations =
        write_profile("zero-iterations", &format!("{{\"users\":[{zero_entry}]}}"));
    assert!(
        matches!(
            load_auth_file(&zero_iterations),
            Err(BrokerError::Protocol(
                BrokerProtocolError::AuthFileMalformedEntry { .. }
            ))
        ),
        "zero iterations must be rejected"
    );
    std::fs::remove_file(&zero_iterations).ok();
}

#[test]
fn auth_file_rejects_unknown_top_level_and_entry_fields() {
    let alice = new_auth_entry("alice", "s1", AUTH_HASH_ITERATIONS);
    let top_level = write_profile(
        "unknown-top",
        &format!(r#"{{"users":[{alice}],"extra":true}}"#),
    );
    let entry_body = format!(
        r#"{{"users":[{}, "unexpected": true}}]}}"#,
        alice.to_string().trim_end_matches('}')
    );
    let entry = write_profile("unknown-entry", &entry_body);
    for path in [top_level, entry] {
        assert!(
            matches!(
                load_auth_file(&path),
                Err(BrokerError::Protocol(BrokerProtocolError::AuthFileJson(_)))
            ),
            "unknown field must fail closed"
        );
        std::fs::remove_file(&path).ok();
    }
}

#[test]
fn auth_file_parses_groups_and_rejects_invalid_or_duplicate_memberships() {
    let alice = new_auth_entry("alice", "s1", AUTH_HASH_ITERATIONS).to_string();
    let body = format!(
        "{{\"users\":[{},\"groups\":[\"ops\",\"dev\"]}}]}}",
        alice.strip_suffix('}').unwrap()
    );
    let f = write_profile("groups", &body);
    let profile = load_auth_file(&f).unwrap();
    let connect = connect_with(Some("alice"), Some("s1"));
    assert_eq!(profile.authenticate(&connect), AuthResult::Allow);
    assert_eq!(
        profile.identity_groups(&connect, "alice"),
        vec!["ops", "dev"]
    );
    assert!(profile.identity_groups(&connect, "bob").is_empty());

    for groups in [r#"[""]"#, r#"[" ops"]"#, r#"["ops","ops"]"#] {
        let alice = new_auth_entry("alice", "s1", AUTH_HASH_ITERATIONS).to_string();
        let body = format!(
            "{{\"users\":[{},\"groups\":{groups}}}]}}",
            alice.strip_suffix('}').unwrap()
        );
        let f = write_profile("bad-groups", &body);
        assert!(
            matches!(
                load_auth_file(&f),
                Err(BrokerError::Protocol(
                    BrokerProtocolError::AuthFileInvalidGroup { .. }
                ))
            ),
            "accepted groups {groups}"
        );
        std::fs::remove_file(&f).ok();
    }
    std::fs::remove_file(&f).ok();
}

#[test]
fn auth_file_rejects_invalid_and_duplicate_users() {
    let alice = new_auth_entry("alice", "s1", AUTH_HASH_ITERATIONS);
    let duplicate = new_auth_entry("alice", "s2", AUTH_HASH_ITERATIONS);
    let duplicate_path = write_profile(
        "duplicate-user",
        &format!("{{\"users\":[{alice},{duplicate}]}}"),
    );
    match load_auth_file(&duplicate_path) {
        Err(BrokerError::Protocol(BrokerProtocolError::AuthFileDuplicateUser { user })) => {
            assert_eq!(user, "alice");
        }
        Ok(_) => panic!("duplicate users must be rejected"),
        Err(other) => panic!("unexpected duplicate-user error: {other:?}"),
    }
    std::fs::remove_file(&duplicate_path).ok();

    for (index, user) in ["", " alice", "alice "].into_iter().enumerate() {
        let entry = new_auth_entry(user, "s1", AUTH_HASH_ITERATIONS);
        let path = write_profile(
            &format!("invalid-user-{index}"),
            &format!("{{\"users\":[{entry}]}}"),
        );
        match load_auth_file(&path) {
            Err(BrokerError::Protocol(BrokerProtocolError::AuthFileInvalidUser {
                user: rejected,
            })) => assert_eq!(rejected, user),
            Ok(_) => panic!("invalid user {user:?} must be rejected"),
            Err(other) => panic!("unexpected invalid-user error: {other:?}"),
        }
        std::fs::remove_file(&path).ok();
    }
}
