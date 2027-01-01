#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Real CLI broker dependency-file content hot reload tests.

use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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

fn cert(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("mqtt-py")
        .join("tests")
        .join("certs")
        .join(name)
}

fn toml_path(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

fn unique_dir(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "mqtt-cli-reload-{label}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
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

fn write_auth(path: &Path, user: &str, password: &str) {
    let entry = mqtt_broker::new_auth_entry(user, password, mqtt_broker::AUTH_HASH_ITERATIONS);
    std::fs::write(
        path,
        format!(
            "{{\"users\":[{},\"groups\":[\"ops\"]}}]}}",
            entry.to_string().trim_end_matches('}')
        ),
    )
    .unwrap();
}

fn write_acl(path: &Path, topic: &str) {
    std::fs::write(
        path,
        format!(
            "{{\"groups\":[{{\"group\":\"ops\",\"publish\":[\"{topic}#\"],\"subscribe\":[\"{topic}#\"]}}]}}"
        ),
    )
    .unwrap();
}

fn wait_port(port: u16, child: &mut ChildGuard) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if TcpStream::connect(format!("127.0.0.1:{port}")).is_ok() {
            return;
        }
        assert!(child.0.try_wait().unwrap().is_none(), "broker exited");
        assert!(Instant::now() < deadline, "broker port {port} not ready");
        std::thread::sleep(Duration::from_millis(30));
    }
}

fn wait_until(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        if condition() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "condition not reached before deadline"
        );
        std::thread::sleep(Duration::from_millis(120));
    }
}

fn publish_auth(uri: &str, user: &str, password: &str, topic: &str) -> bool {
    let authenticated = uri.replacen("://", &format!("://{user}:{password}@"), 1);
    mqtt()
        .args([
            "pub",
            "-q",
            "-u",
            &authenticated,
            "--protocol-version",
            "5.0",
            "--connect-timeout",
            "2",
            "--qos",
            "1",
            "--wait",
            "--ack-timeout",
            "2",
            topic,
            "ok",
        ])
        .output()
        .unwrap()
        .status
        .success()
}

fn publish_mtls(uri: &str, client_name: Option<&str>) -> bool {
    let mut command = mqtt();
    command
        .args(["pub", "-q", "-u", uri, "--ca"])
        .arg(cert("ca.crt"));
    if let Some(name) = client_name {
        command
            .arg("--cert")
            .arg(cert(&format!("{name}.crt")))
            .arg("--key")
            .arg(cert(&format!("{name}.key")));
    }
    command
        .args([
            "--connect-timeout",
            "2",
            "--qos",
            "1",
            "--wait",
            "--ack-timeout",
            "2",
            "reload/tls",
            "ok",
        ])
        .output()
        .unwrap()
        .status
        .success()
}

#[test]
fn auth_file_content_change_reloads_without_toml_change_and_retains_on_failure() {
    let dir = unique_dir("auth");
    let config = dir.join("broker.toml");
    let auth = dir.join("users.json");
    let acl = dir.join("acl.json");
    let port = free_port();
    let uri = format!("mqtt://127.0.0.1:{port}");
    write_auth(&auth, "alice", "old-password");
    write_acl(&acl, "");
    std::fs::write(
        &config,
        format!(
            "listeners = [\"{uri}\"]\nauth_file = \"{}\"\nacl_file = \"{}\"\nrequire_auth = true\n",
            toml_path(&auth),
            toml_path(&acl)
        ),
    )
    .unwrap();
    let mut child = ChildGuard(
        mqtt()
            .args(["broker", "-q", "--config"])
            .arg(&config)
            .spawn()
            .unwrap(),
    );
    wait_port(port, &mut child);
    wait_until(|| publish_auth(&uri, "alice", "old-password", "auth/test"));
    assert!(!publish_auth(&uri, "alice", "next-password", "auth/test"));

    write_auth(&auth, "alice", "next-password");
    wait_until(|| publish_auth(&uri, "alice", "next-password", "auth/test"));
    assert!(!publish_auth(&uri, "alice", "old-password", "auth/test"));

    std::fs::write(&auth, "{not valid json").unwrap();
    std::thread::sleep(Duration::from_millis(1600));
    assert!(publish_auth(&uri, "alice", "next-password", "auth/test"));
    assert!(!publish_auth(&uri, "alice", "old-password", "auth/test"));

    write_auth(&auth, "alice", "final-password");
    wait_until(|| publish_auth(&uri, "alice", "final-password", "auth/test"));
    assert!(!publish_auth(&uri, "alice", "next-password", "auth/test"));
    drop(child);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn cli_only_acl_file_content_change_reloads_without_config_file() {
    let dir = unique_dir("acl");
    let auth = dir.join("users.json");
    let acl = dir.join("acl.json");
    let port = free_port();
    let uri = format!("mqtt://127.0.0.1:{port}");
    write_auth(&auth, "alice", "secret");
    write_acl(&acl, "allowed/");
    let mut child = ChildGuard(
        mqtt()
            .args([
                "broker",
                "-q",
                "--listen",
                &uri,
                "--auth-file",
                auth.to_str().unwrap(),
                "--acl-file",
                acl.to_str().unwrap(),
            ])
            .spawn()
            .unwrap(),
    );
    wait_port(port, &mut child);
    wait_until(|| publish_auth(&uri, "alice", "secret", "allowed/one"));
    assert!(!publish_auth(&uri, "alice", "secret", "blocked/one"));

    write_acl(&acl, "blocked/");
    wait_until(|| publish_auth(&uri, "alice", "secret", "blocked/one"));
    assert!(!publish_auth(&uri, "alice", "secret", "allowed/one"));

    std::fs::write(&acl, "{bad acl").unwrap();
    std::thread::sleep(Duration::from_millis(1600));
    assert!(publish_auth(&uri, "alice", "secret", "blocked/one"));
    assert!(!publish_auth(&uri, "alice", "secret", "allowed/one"));

    write_acl(&acl, "final/");
    wait_until(|| publish_auth(&uri, "alice", "secret", "final/one"));
    assert!(!publish_auth(&uri, "alice", "secret", "blocked/one"));
    drop(child);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn tls_client_ca_file_content_change_rotates_mtls_and_keeps_last_valid() {
    let dir = unique_dir("tls");
    let config = dir.join("broker.toml");
    let ca_copy = dir.join("client-ca.crt");
    std::fs::copy(cert("ca.crt"), &ca_copy).unwrap();
    let port = free_port();
    let uri = format!("mqtts://127.0.0.1:{port}");
    std::fs::write(
        &config,
        format!(
            "listeners = [\"{uri}\"]\ntls_cert = \"{}\"\ntls_key = \"{}\"\ntls_client_ca = \"{}\"\n",
            toml_path(&cert("server.crt")),
            toml_path(&cert("server.key")),
            toml_path(&ca_copy)
        ),
    )
    .unwrap();
    let mut child = ChildGuard(
        mqtt()
            .args(["broker", "-q", "--config"])
            .arg(&config)
            .spawn()
            .unwrap(),
    );
    wait_port(port, &mut child);
    wait_until(|| publish_mtls(&uri, Some("client")));
    assert!(!publish_mtls(&uri, None));
    assert!(!publish_mtls(&uri, Some("alt-client")));

    std::fs::copy(cert("alt-ca.crt"), &ca_copy).unwrap();
    wait_until(|| publish_mtls(&uri, Some("alt-client")));
    assert!(!publish_mtls(&uri, Some("client")));

    std::fs::write(&ca_copy, "not a certificate").unwrap();
    std::thread::sleep(Duration::from_millis(1600));
    assert!(publish_mtls(&uri, Some("alt-client")));
    assert!(!publish_mtls(&uri, Some("client")));

    std::fs::copy(cert("ca.crt"), &ca_copy).unwrap();
    wait_until(|| publish_mtls(&uri, Some("client")));
    assert!(!publish_mtls(&uri, Some("alt-client")));
    drop(child);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn listener_auth_dependency_change_is_isolated_to_that_listener() {
    let dir = unique_dir("listener");
    let config = dir.join("broker.toml");
    let alice_auth = dir.join("alice.json");
    let bob_auth = dir.join("bob.json");
    let first = free_port();
    let second = free_port();
    let uri1 = format!("mqtt://127.0.0.1:{first}");
    let uri2 = format!("mqtt://127.0.0.1:{second}");
    write_auth(&alice_auth, "alice", "alice-one");
    write_auth(&bob_auth, "bob", "bob-one");
    std::fs::write(
        &config,
        format!(
            "listeners = [\"{uri1}\", \"{uri2}\"]\n\n[listener_security.\"{uri1}\"]\nrequire_auth = true\nauth_file = \"{}\"\n\n[listener_security.\"{uri2}\"]\nrequire_auth = true\nauth_file = \"{}\"\n",
            toml_path(&alice_auth),
            toml_path(&bob_auth)
        ),
    )
    .unwrap();
    let mut child = ChildGuard(
        mqtt()
            .args(["broker", "-q", "--config"])
            .arg(&config)
            .spawn()
            .unwrap(),
    );
    wait_port(first, &mut child);
    wait_port(second, &mut child);
    wait_until(|| publish_auth(&uri1, "alice", "alice-one", "listener/one"));
    wait_until(|| publish_auth(&uri2, "bob", "bob-one", "listener/two"));
    assert!(!publish_auth(&uri1, "alice", "alice-two", "listener/one"));

    write_auth(&alice_auth, "alice", "alice-two");
    wait_until(|| publish_auth(&uri1, "alice", "alice-two", "listener/one"));
    assert!(!publish_auth(&uri1, "alice", "alice-one", "listener/one"));
    assert!(publish_auth(&uri2, "bob", "bob-one", "listener/two"));
    assert!(!publish_auth(&uri2, "alice", "alice-two", "listener/two"));

    std::fs::write(&bob_auth, "{broken").unwrap();
    std::thread::sleep(Duration::from_millis(1600));
    assert!(publish_auth(&uri1, "alice", "alice-two", "listener/one"));
    assert!(publish_auth(&uri2, "bob", "bob-one", "listener/two"));
    drop(child);
    let _ = std::fs::remove_dir_all(dir);
}
