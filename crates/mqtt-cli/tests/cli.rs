//! Exercise the built CLI's success/error paths, stream isolation,
//! terminal fallback, NO_COLOR, completions, and usage errors.
//!
//! Run with `cargo test -p rs-mqtt-cli --test cli`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::{TcpListener, TcpStream};
use std::process::{Command, Stdio};

fn mqtt() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_mqtt"));
    c.env("MQTT_LANG", "en");
    c.stdout(Stdio::piped()).stderr(Stdio::piped());
    c
}

/// Reserve and release an ephemeral port; a small reuse race is acceptable here.
fn free_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

/// Start a quiet broker subprocess.
fn spawn_broker(port: u16) -> std::process::Child {
    Command::new(env!("CARGO_BIN_EXE_mqtt"))
        .args([
            "broker",
            "--quiet",
            "--listen",
            &format!("mqtt://127.0.0.1:{port}"),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap()
}

/// Wait up to ten seconds for the broker listener.
fn wait_port(port: u16) {
    for _ in 0..100 {
        if TcpStream::connect(format!("127.0.0.1:{port}")).is_ok() {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    panic!("broker on port {port} not ready after 10s");
}

// No arguments: usage help on stderr, exit code 2, and empty stdout.

#[test]
fn no_arg_shows_concise_help_with_examples() {
    let out = mqtt().output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(2),
        "no-arg → usage error (help on stderr)"
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stdout.is_empty(), "stdout must carry no business data");
    assert!(
        stderr.contains("Examples"),
        "concise help + examples on stderr"
    );
    assert!(stderr.contains("mqtt sub"), "sub example present");
}

// Usage errors: exit code 2 and stderr diagnostics.

#[test]
fn missing_required_arg_exits_2() {
    let out = mqtt().arg("pub").output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(2),
        "pub without topic → usage error"
    );
    assert!(!out.stderr.is_empty(), "usage hint on stderr");
}

#[test]
fn sub_without_filters_exits_2() {
    let out = mqtt().arg("sub").output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(2),
        "sub without filters → usage error"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("no filters"), "usage hint text");
}

// Completions: script on stdout, exit code 0, and empty stderr.

#[test]
fn completion_scripts_stdout_only() {
    for shell in ["bash", "zsh", "fish", "powershell"] {
        let out = mqtt().args(["completions", shell]).output().unwrap();
        assert_eq!(out.status.code(), Some(0), "completions {shell} rc");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(!stdout.trim().is_empty(), "{shell} script non-empty");
        assert!(!stdout.contains('\u{1b}'), "{shell} script has no ANSI");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.is_empty(), "{shell} stderr polluted: {stderr}");
    }
}

// Publication/subscription round trip and nonterminal stream isolation.

#[test]
fn pub_sub_roundtrip_stream_isolation() {
    let port = free_port();
    let mut broker = spawn_broker(port);
    wait_port(port);
    let uri = format!("mqtt://127.0.0.1:{port}");

    // Retain the message so a later subscriber receives it; publication keeps stdout empty.
    let p = mqtt()
        .args(["pub", "-u", &uri, "--retain", "cli-test/1", "hello-cli"])
        .output()
        .unwrap();
    assert_eq!(
        p.status.code(),
        Some(0),
        "pub stderr: {}",
        String::from_utf8_lossy(&p.stderr)
    );
    assert!(
        p.stdout.is_empty(),
        "pub stdout must be empty (no log contamination)"
    );

    // Nonterminal subscriptions emit plain data on stdout and no payload on stderr.
    let s = mqtt()
        .args(["sub", "-u", &uri, "--count", "1", "cli-test/+"])
        .output()
        .unwrap();
    assert_eq!(
        s.status.code(),
        Some(0),
        "sub stderr: {}",
        String::from_utf8_lossy(&s.stderr)
    );
    let stdout = String::from_utf8_lossy(&s.stdout);
    assert!(stdout.contains("cli-test/1"), "topic on stdout");
    assert!(stdout.contains("hello-cli"), "payload on stdout");
    assert!(!stdout.contains('\u{1b}'), "no ANSI in non-TTY stdout");
    let stderr = String::from_utf8_lossy(&s.stderr);
    assert!(
        !stderr.contains("hello-cli"),
        "business data must not go to stderr"
    );

    broker.kill().ok();
    let _ = broker.wait();
}

// Connection failures return code 3 with a recovery hint on stderr.

#[test]
fn connect_failure_exits_3_with_hint() {
    let port = free_port(); // The released port should refuse connections.
    let out = mqtt()
        .args([
            "pub",
            "-u",
            &format!("mqtt://127.0.0.1:{port}"),
            "--connect-timeout",
            "2",
            "cli-test/1",
            "x",
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(3), "connect failure → exit 3");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("connect failed"), "error diagnostic");
    assert!(stderr.contains("hint"), "next-step suggestion");
}

// NO_COLOR disables terminal color and animated progress.

#[test]
fn bench_no_color_disables_progress_animation() {
    let port = free_port();
    let mut broker = spawn_broker(port);
    wait_port(port);
    let out = Command::new(env!("CARGO_BIN_EXE_mqtt"))
        .env("NO_COLOR", "1")
        .args([
            "bench",
            "-u",
            &format!("mqtt://127.0.0.1:{port}"),
            "--quiet",
            "--connections",
            "1",
            "--rate",
            "50",
            "--duration",
            "2",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "bench stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stdout.contains("== bench report =="), "report on stdout");
    assert!(!stdout.contains('\u{1b}'), "no ANSI in stdout");
    assert!(!stderr.contains('\u{1b}'), "no ANSI in stderr");
    assert!(
        !stderr.contains('\r'),
        "no \\r progress frames under NO_COLOR"
    );
    broker.kill().ok();
    let _ = broker.wait();
}

// Authentication-file startup and configuration failures.

#[test]
fn auth_file_missing_errors() {
    let missing =
        std::env::temp_dir().join(format!("mqtt-auth-cli-missing-{}.json", std::process::id()));
    let out = mqtt()
        .args([
            "broker",
            "--auth-file",
            &missing.to_string_lossy(),
            "--listen",
            "mqtt://127.0.0.1:18991",
        ])
        .output()
        .unwrap();
    assert_ne!(
        out.status.code(),
        Some(0),
        "missing auth-file must be an error"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("auth-file"),
        "error mentions --auth-file: {stderr}"
    );
}

#[test]
fn auth_hash_rejects_invalid_usernames() {
    for user in ["", " alice", "alice ", " alice "] {
        let out = mqtt().args(["auth-hash", user, "secret"]).output().unwrap();
        assert_eq!(
            out.status.code(),
            Some(2),
            "user {user:?} must be a usage error"
        );
        assert!(
            out.stdout.is_empty(),
            "user {user:?} must not print an entry"
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("invalid username") || stderr.contains("Invalid username"),
            "missing diagnostic for {user:?}: {stderr}"
        );
    }
}

#[test]
fn auth_hash_prints_valid_entry() {
    let out = mqtt()
        .args(["auth-hash", "alice", "secret"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0));
    assert!(out.stderr.is_empty());
    let stdout = String::from_utf8_lossy(&out.stdout);
    let entry: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(entry["user"], "alice");
    assert_eq!(entry["iterations"], mqtt_broker::AUTH_HASH_ITERATIONS);
}

#[test]
fn auth_hash_rejects_zero_iterations() {
    let out = mqtt()
        .args(["auth-hash", "alice", "secret", "--iterations", "0"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(out.stdout.is_empty(), "must not print an entry");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("iterations"),
        "missing iterations diagnostic: {stderr}"
    );
}

#[test]
fn auth_file_starts_broker() {
    let f = std::env::temp_dir().join(format!("mqtt-auth-cli-{}.json", std::process::id()));
    let entry = mqtt_broker::new_auth_entry("alice", "s1", mqtt_broker::AUTH_HASH_ITERATIONS);
    std::fs::write(&f, format!("{{\"users\":[{entry}]}}")).unwrap();
    let port = free_port();
    let mut broker = mqtt()
        .args([
            "broker",
            "--auth-file",
            &f.to_string_lossy(),
            "--listen",
            &format!("mqtt://127.0.0.1:{port}"),
            "-q",
        ])
        .spawn()
        .unwrap();
    wait_port(port);
    let _ = broker.kill();
    let _ = broker.wait();
    let _ = std::fs::remove_file(&f);
}
