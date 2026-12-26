#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Real CLI TLS, mTLS, and profile behavior against local brokers.

use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn certs() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("mqtt-py")
        .join("tests")
        .join("certs")
}

fn wait_port(port: u16) {
    for _ in 0..100 {
        if TcpStream::connect(format!("127.0.0.1:{port}")).is_ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("broker on port {port} not ready");
}

fn mqtt() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mqtt"));
    command
        .env("MQTT_LANG", "en")
        .env("NO_COLOR", "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

fn spawn_tls_broker(port: u16, scheme: &str, mtls: bool) -> ChildGuard {
    let certs = certs();
    let mut command = Command::new(env!("CARGO_BIN_EXE_mqtt"));
    command
        .args([
            "broker",
            "-q",
            "--listen",
            &format!("{scheme}://127.0.0.1:{port}"),
            "--tls-cert",
        ])
        .arg(certs.join("server.crt"))
        .arg("--tls-key")
        .arg(certs.join("server.key"));
    if mtls {
        command.arg("--tls-client-ca").arg(certs.join("ca.crt"));
    }
    let child = command
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let guard = ChildGuard(child);
    wait_port(port);
    guard
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn unique_temp_dir(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!("mqtt-cli-{label}-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn listener_reload_changes_mtls_only_after_complete_validation() {
    let dir = unique_temp_dir("reload");
    let path = dir.join("broker.toml");
    let first = free_port();
    let second = free_port();
    let uri = format!("mqtts://127.0.0.1:{first}");
    let other = format!("mqtts://127.0.0.1:{second}");
    let ca = certs().join("ca.crt");
    let base = format!(
        "listeners = ['{uri}', '{other}']\ntls_cert = '{}'\ntls_key = '{}'\n",
        certs().join("server.crt").display(),
        certs().join("server.key").display()
    );
    let enforce = format!(
        "{base}[listener_security.'{uri}']\ntls_client_ca = '{}'\n",
        ca.display()
    );
    std::fs::write(&path, &base).unwrap();
    let broker = ChildGuard(
        mqtt()
            .args(["broker", "--config"])
            .arg(&path)
            .spawn()
            .unwrap(),
    );
    wait_port(first);
    wait_port(second);
    let send = |target: &str, client: bool| {
        let mut cmd = mqtt();
        cmd.args(["pub", "-u", target, "--ca"]).arg(&ca);
        if client {
            cmd.arg("--cert")
                .arg(certs().join("client.crt"))
                .arg("--key")
                .arg(certs().join("client.key"));
        }
        cmd.args([
            "--connect-timeout",
            "2",
            "--qos",
            "1",
            "--wait",
            "reload/test",
            "ok",
        ])
        .output()
        .unwrap()
        .status
        .success()
    };
    assert!(send(&uri, false));
    std::fs::write(&path, &enforce).unwrap();
    std::thread::sleep(Duration::from_millis(1800));
    assert!(!send(&uri, false));
    assert!(send(&uri, true));
    assert!(send(&other, false));
    std::fs::write(
        &path,
        format!("{base}[listener_security.'{other}']\ntls_client_ca = 'missing.pem'\n"),
    )
    .unwrap();
    std::thread::sleep(Duration::from_millis(1800));
    assert!(!send(&uri, false));
    assert!(send(&uri, true));
    std::fs::write(&path, base).unwrap();
    std::thread::sleep(Duration::from_millis(1800));
    assert!(send(&uri, false));
    drop(broker);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn listener_auth_is_isolated_and_reload_keeps_last_valid_policy() {
    let dir = unique_temp_dir("auth-reload");
    let path = dir.join("broker.toml");
    let first = free_port();
    let second = free_port();
    let uri = format!("mqtt://127.0.0.1:{first}");
    let other = format!("mqtt://127.0.0.1:{second}");
    let alice = dir.join("alice.json");
    let bob = dir.join("bob.json");
    std::fs::write(
        &alice,
        format!(
            "{{\"users\":[{}]}}",
            mqtt_broker::auth_hash::new_auth_entry(
                "alice",
                "secret",
                mqtt_broker::auth_hash::AUTH_HASH_ITERATIONS
            )
        ),
    )
    .unwrap();
    std::fs::write(
        &bob,
        format!(
            "{{\"users\":[{}]}}",
            mqtt_broker::auth_hash::new_auth_entry(
                "bob",
                "secret",
                mqtt_broker::auth_hash::AUTH_HASH_ITERATIONS
            )
        ),
    )
    .unwrap();
    let base = format!("listeners = ['{uri}', '{other}']\n");
    let alice_only = format!(
        "{base}[listener_security.'{uri}']\nrequire_auth = true\nauth_file = '{}'\n",
        alice.display()
    );
    let bob_only = format!(
        "{base}[listener_security.'{other}']\nrequire_auth = true\nauth_file = '{}'\n",
        bob.display()
    );
    let broken = format!(
        "{base}[listener_security.'{other}']\nrequire_auth = true\nauth_file = 'missing.json'\n"
    );
    std::fs::write(&path, &alice_only).unwrap();
    let broker = ChildGuard(
        mqtt()
            .args(["broker", "--config"])
            .arg(&path)
            .spawn()
            .unwrap(),
    );
    wait_port(first);
    wait_port(second);
    let publish = |target: &str, credentials: Option<(&str, &str)>| {
        let uri = match credentials {
            Some((user, password)) => target.replacen("://", &format!("://{user}:{password}@"), 1),
            None => target.to_string(),
        };
        mqtt()
            .args([
                "pub",
                "-u",
                &uri,
                "--qos",
                "0",
                "--connect-timeout",
                "2",
                "listener/auth",
                "ok",
            ])
            .output()
            .unwrap()
            .status
            .success()
    };
    assert!(!publish(&uri, None));
    assert!(publish(&uri, Some(("alice", "secret"))));
    assert!(publish(&other, None));

    std::fs::write(&path, &bob_only).unwrap();
    std::thread::sleep(Duration::from_millis(1800));
    assert!(publish(&uri, None));
    assert!(!publish(&other, None));
    assert!(!publish(&other, Some(("alice", "secret"))));
    assert!(publish(&other, Some(("bob", "secret"))));

    std::fs::write(&path, &broken).unwrap();
    std::thread::sleep(Duration::from_millis(1800));
    assert!(publish(&other, Some(("bob", "secret"))));
    assert!(!publish(&other, None));
    drop(broker);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn custom_ca_connects_mqtts_and_wss_round_trip() {
    let ca = certs().join("ca.crt");
    for (scheme, suffix) in [("mqtts", ""), ("wss", "/mqtt")] {
        let port = free_port();
        let _broker = spawn_tls_broker(port, scheme, false);
        let uri = format!("{scheme}://127.0.0.1:{port}{suffix}");

        let publish = mqtt()
            .args([
                "pub",
                "-u",
                &uri,
                "--ca",
                ca.to_str().unwrap(),
                "--retain",
                "--qos",
                "1",
                "--wait",
                "--connect-timeout",
                "3",
                "cli-tls/test",
                "hello-tls",
            ])
            .output()
            .unwrap();
        assert_eq!(
            publish.status.code(),
            Some(0),
            "{scheme} pub stderr: {}",
            text(&publish.stderr)
        );

        let subscribe = mqtt()
            .args([
                "sub",
                "-u",
                &uri,
                "--ca",
                ca.to_str().unwrap(),
                "--count",
                "1",
                "--timeout",
                "5",
                "--connect-timeout",
                "3",
                "cli-tls/+",
            ])
            .output()
            .unwrap();
        assert_eq!(
            subscribe.status.code(),
            Some(0),
            "{scheme} sub stderr: {}",
            text(&subscribe.stderr)
        );
        assert!(
            text(&subscribe.stdout).contains("cli-tls/test hello-tls"),
            "{scheme} sub stdout: {}",
            text(&subscribe.stdout)
        );
    }
}

#[test]
fn untrusted_ca_fails_without_bypass() {
    let port = free_port();
    let _broker = spawn_tls_broker(port, "mqtts", false);
    let uri = format!("mqtts://127.0.0.1:{port}");
    let out = mqtt()
        .args([
            "pub",
            "-u",
            &uri,
            "--connect-timeout",
            "2",
            "cli-tls/denied",
            "x",
        ])
        .output()
        .unwrap();
    assert_ne!(out.status.code(), Some(0));
    assert!(out.stdout.is_empty(), "stdout must stay empty");
    assert!(!out.stderr.is_empty(), "diagnostic expected on stderr");
}

#[test]
fn mtls_requires_matching_certificate_and_key() {
    let port = free_port();
    let _broker = spawn_tls_broker(port, "mqtts", true);
    let uri = format!("mqtts://127.0.0.1:{port}");
    let certs = certs();
    let ca = certs.join("ca.crt");
    let cert = certs.join("client.crt");
    let key = certs.join("client.key");

    let allowed = mqtt()
        .args([
            "pub",
            "-u",
            &uri,
            "--ca",
            ca.to_str().unwrap(),
            "--cert",
            cert.to_str().unwrap(),
            "--key",
            key.to_str().unwrap(),
            "--qos",
            "1",
            "--wait",
            "--connect-timeout",
            "3",
            "cli-tls/mtls",
            "ok",
        ])
        .output()
        .unwrap();
    assert_eq!(
        allowed.status.code(),
        Some(0),
        "mTLS pub stderr: {}",
        text(&allowed.stderr)
    );

    let missing_client_cert = mqtt()
        .args([
            "pub",
            "-u",
            &uri,
            "--ca",
            ca.to_str().unwrap(),
            "--connect-timeout",
            "2",
            "cli-tls/mtls",
            "no-client-cert",
        ])
        .output()
        .unwrap();
    assert_ne!(missing_client_cert.status.code(), Some(0));
    assert!(missing_client_cert.stdout.is_empty());

    let missing_key = mqtt()
        .args([
            "pub",
            "-u",
            &uri,
            "--ca",
            ca.to_str().unwrap(),
            "--cert",
            cert.to_str().unwrap(),
            "--connect-timeout",
            "2",
            "cli-tls/mtls",
            "no-key",
        ])
        .output()
        .unwrap();
    assert_eq!(missing_key.status.code(), Some(2));
    assert!(missing_key.stdout.is_empty());
    assert!(!missing_key.stderr.is_empty());
}

#[test]
fn unreadable_ca_fails_before_connecting() {
    let missing =
        std::env::temp_dir().join(format!("mqtt-cli-missing-ca-{}.pem", std::process::id()));
    let out = mqtt()
        .args([
            "pub",
            "-u",
            "mqtt://127.0.0.1:1",
            "--ca",
            missing.to_str().unwrap(),
            "cli-tls/test",
            "x",
        ])
        .output()
        .unwrap();
    assert_ne!(out.status.code(), Some(0));
    assert_ne!(out.status.code(), Some(3), "must fail before dialing");
    assert!(out.stdout.is_empty());
    assert!(!out.stderr.is_empty());
}

#[test]
fn profile_tls_fields_apply_and_workers_inherit_them() {
    let dir = unique_temp_dir("profile-tls");
    std::fs::copy(certs().join("ca.crt"), dir.join("ca.crt")).unwrap();
    let config = dir.join("cli.toml");
    let port = free_port();
    let _broker = spawn_tls_broker(port, "mqtts", false);
    let uri = format!("mqtts://127.0.0.1:{port}");

    let add = mqtt()
        .env("MQTT_CLI_HOME", &config)
        .current_dir(&dir)
        .args(["config", "add", "tlsprof", "--uri", &uri, "--ca", "ca.crt"])
        .output()
        .unwrap();
    assert!(
        add.status.success(),
        "config add stderr: {}",
        text(&add.stderr)
    );

    let publish = mqtt()
        .env("MQTT_CLI_HOME", &config)
        .current_dir(&dir)
        .args([
            "pub",
            "-p",
            "tlsprof",
            "--retain",
            "--qos",
            "1",
            "--wait",
            "--connect-timeout",
            "3",
            "cli-tls/profile",
            "profile-ok",
        ])
        .output()
        .unwrap();
    assert_eq!(
        publish.status.code(),
        Some(0),
        "profile pub stderr: {}",
        text(&publish.stderr)
    );

    let profile_with_explicit_uri = mqtt()
        .env("MQTT_CLI_HOME", &config)
        .current_dir(&dir)
        .args([
            "pub",
            "-p",
            "tlsprof",
            "-u",
            &uri,
            "--qos",
            "1",
            "--wait",
            "--connect-timeout",
            "3",
            "cli-tls/explicit-uri",
            "uri-ok",
        ])
        .output()
        .unwrap();
    assert_eq!(
        profile_with_explicit_uri.status.code(),
        Some(0),
        "profile metadata with explicit URI stderr: {}",
        text(&profile_with_explicit_uri.stderr)
    );

    let subscribe = mqtt()
        .env("MQTT_CLI_HOME", &config)
        .current_dir(&dir)
        .args([
            "sub",
            "-p",
            "tlsprof",
            "--count",
            "1",
            "--timeout",
            "5",
            "--connect-timeout",
            "3",
            "cli-tls/+",
        ])
        .output()
        .unwrap();
    assert_eq!(
        subscribe.status.code(),
        Some(0),
        "profile sub stderr: {}",
        text(&subscribe.stderr)
    );
    assert!(text(&subscribe.stdout).contains("cli-tls/profile profile-ok"));

    let use_default = mqtt()
        .env("MQTT_CLI_HOME", &config)
        .current_dir(&dir)
        .args(["config", "use", "tlsprof"])
        .output()
        .unwrap();
    assert!(use_default.status.success());

    let default_publish = mqtt()
        .env("MQTT_CLI_HOME", &config)
        .current_dir(&dir)
        .args([
            "pub",
            "--qos",
            "1",
            "--wait",
            "--connect-timeout",
            "3",
            "cli-tls/default",
            "default-ok",
        ])
        .output()
        .unwrap();
    assert_eq!(
        default_publish.status.code(),
        Some(0),
        "default profile pub stderr: {}",
        text(&default_publish.stderr)
    );

    let bench = mqtt()
        .env("MQTT_CLI_HOME", &config)
        .current_dir(&dir)
        .args([
            "bench",
            "-p",
            "tlsprof",
            "--quiet",
            "--processes",
            "2",
            "--connections",
            "1",
            "--rate",
            "10",
            "--duration",
            "1",
        ])
        .output()
        .unwrap();
    assert_eq!(
        bench.status.code(),
        Some(0),
        "TLS bench stderr: {}",
        text(&bench.stderr)
    );
    assert!(text(&bench.stdout).contains("bench merged (multi-process)"));

    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn profile_username_applies_unless_uri_userinfo_overrides_it() {
    let dir = unique_temp_dir("profile-user");
    let config = dir.join("cli.toml");
    let acl = dir.join("acl.json");
    std::fs::write(
        &acl,
        r#"{"principals":[{"principal":"alice","publish":["cli-auth/#"],"subscribe":[]}]}"#,
    )
    .unwrap();
    let port = free_port();
    let uri = format!("mqtt://127.0.0.1:{port}");
    let broker = Command::new(env!("CARGO_BIN_EXE_mqtt"))
        .args([
            "broker",
            "-q",
            "--listen",
            &uri,
            "--acl-file",
            acl.to_str().unwrap(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let _broker = ChildGuard(broker);
    wait_port(port);

    for (name, username) in [("right", "alice"), ("wrong", "nobody")] {
        let out = mqtt()
            .env("MQTT_CLI_HOME", &config)
            .args(["config", "add", name, "--uri", &uri, "--username", username])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "config add stderr: {}",
            text(&out.stderr)
        );
    }

    let via_profile = mqtt()
        .env("MQTT_CLI_HOME", &config)
        .args([
            "pub",
            "-p",
            "right",
            "--qos",
            "1",
            "--wait",
            "--connect-timeout",
            "3",
            "cli-auth/profile",
            "ok",
        ])
        .output()
        .unwrap();
    assert_eq!(
        via_profile.status.code(),
        Some(0),
        "profile username stderr: {}",
        text(&via_profile.stderr)
    );

    let uri_wins = mqtt()
        .env("MQTT_CLI_HOME", &config)
        .args([
            "pub",
            "-p",
            "wrong",
            "-u",
            &format!("mqtt://alice@127.0.0.1:{port}"),
            "--qos",
            "1",
            "--wait",
            "--connect-timeout",
            "3",
            "cli-auth/uri",
            "ok",
        ])
        .output()
        .unwrap();
    assert_eq!(
        uri_wins.status.code(),
        Some(0),
        "URI credentials stderr: {}",
        text(&uri_wins.stderr)
    );

    let explicit_username = mqtt()
        .env("MQTT_CLI_HOME", &config)
        .args([
            "pub",
            "-u",
            &format!("mqtt://nobody@127.0.0.1:{port}"),
            "--username",
            "alice",
            "--qos",
            "1",
            "--wait",
            "--connect-timeout",
            "3",
            "cli-auth/cli-username",
            "ok",
        ])
        .output()
        .unwrap();
    assert_eq!(
        explicit_username.status.code(),
        Some(0),
        "explicit --username stderr: {}",
        text(&explicit_username.stderr)
    );

    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn explicit_uri_skips_default_profile_metadata() {
    let dir = unique_temp_dir("profile-skip");
    let config = dir.join("cli.toml");
    let port = free_port();
    let uri = format!("mqtt://127.0.0.1:{port}");
    let broker = Command::new(env!("CARGO_BIN_EXE_mqtt"))
        .args(["broker", "-q", "--listen", &uri])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let _broker = ChildGuard(broker);
    wait_port(port);

    let add = mqtt()
        .env("MQTT_CLI_HOME", &config)
        .args([
            "config",
            "add",
            "broken",
            "--uri",
            "mqtts://127.0.0.1:1",
            "--ca",
            "definitely-missing-ca.pem",
            "--username",
            "nobody",
        ])
        .output()
        .unwrap();
    assert!(add.status.success());
    let use_default = mqtt()
        .env("MQTT_CLI_HOME", &config)
        .args(["config", "use", "broken"])
        .output()
        .unwrap();
    assert!(use_default.status.success());

    let out = mqtt()
        .env("MQTT_CLI_HOME", &config)
        .args([
            "pub",
            "-u",
            &uri,
            "--qos",
            "0",
            "--connect-timeout",
            "3",
            "cli-profile/explicit-uri",
            "ok",
        ])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "explicit URI must skip default profile metadata: {}",
        text(&out.stderr)
    );

    let _ = std::fs::remove_dir_all(dir);
}
