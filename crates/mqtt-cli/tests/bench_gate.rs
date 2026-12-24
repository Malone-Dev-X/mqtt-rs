//! Exercise benchmark subprocesses against local brokers, including fanout and workers.
//!
//! Reports retain their single-process and merged-process labels on stdout.
//!
//! Run with `cargo test -p rs-mqtt-cli --test bench_gate`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::{TcpListener, TcpStream};
use std::process::{Command, Stdio};

#[path = "bench_gate/completions.rs"]
mod completions;

fn mqtt() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_mqtt"));
    c.env("MQTT_LANG", "en");
    c.stdout(Stdio::piped()).stderr(Stdio::piped());
    c
}

/// Find an ephemeral port.
fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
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
    panic!("broker port {port} not ready");
}

fn bench_uri(port: u16) -> String {
    format!("mqtt://127.0.0.1:{port}")
}

/// A single process emits the report header and counters and exits successfully.
#[test]
fn bench_single_process_gate() {
    let port = free_port();
    let mut broker = spawn_broker(port);
    wait_port(port);

    let out = mqtt()
        .args([
            "bench",
            "-u",
            &bench_uri(port),
            "--duration",
            "2",
            "--connections",
            "2",
            "--subscribers",
            "4",
            "--qos",
            "0",
            "--rate",
            "200",
        ])
        .output()
        .unwrap();

    let text = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "bench rc={:?}", out.status);
    assert!(
        text.contains("bench report"),
        "missing report header: {text}"
    );
    assert!(
        text.contains("subscribers:   4"),
        "missing subscribers line: {text}"
    );
    assert!(
        text.contains("published:") && text.contains("delivered:"),
        "missing stats: {text}"
    );

    let _ = broker.kill();
    let _ = broker.wait();
}

/// The parent emits merged worker reports and exits successfully.
#[test]
fn bench_multi_process_gate() {
    let port = free_port();
    let mut broker = spawn_broker(port);
    wait_port(port);

    let out = mqtt()
        .args([
            "bench",
            "-u",
            &bench_uri(port),
            "--processes",
            "2",
            "--duration",
            "2",
            "--connections",
            "1",
            "--rate",
            "100",
        ])
        .output()
        .unwrap();

    let text = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "bench rc={:?}", out.status);
    assert!(
        text.contains("bench merged (multi-process)"),
        "missing merge header: {text}"
    );
    assert!(
        text.contains("processes:     2"),
        "missing processes line: {text}"
    );
    assert!(
        text.contains("published_total:") && text.contains("delivered_total:"),
        "missing merged stats: {text}"
    );

    let _ = broker.kill();
    let _ = broker.wait();
    let count = |key: &str| {
        text.lines()
            .find_map(|line| line.strip_prefix(key))
            .unwrap()
            .trim()
            .parse::<u64>()
            .unwrap()
    };
    assert!(count("published_total:") > 0);
    assert_eq!(
        count("delivered_total:"),
        count("published_total:"),
        "{text}"
    );
}

/// Random streams preserve report counters and identify payloads as (random).
#[test]
fn bench_generate_random_gate() {
    let port = free_port();
    let mut broker = spawn_broker(port);
    wait_port(port);

    let out = mqtt()
        .args([
            "bench",
            "-u",
            &bench_uri(port),
            "--generate",
            "--duration",
            "2",
            "--connections",
            "2",
            "--subscribers",
            "2",
            "--qos",
            "1",
            "--rate",
            "50",
        ])
        .output()
        .unwrap();

    let text = String::from_utf8_lossy(&out.stdout);
    let _ = broker.kill();
    let _ = broker.wait();
    assert!(out.status.success(), "bench --generate rc={:?}", out.status);
    let count = |key: &str| {
        text.lines()
            .find_map(|line| line.strip_prefix(key))
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse::<u64>()
            .unwrap()
    };
    assert!(count("published:") > 0);
    assert_eq!(count("delivered:"), 2 * count("published:"), "{text}");
    assert!(
        text.contains("bench report"),
        "missing report header: {text}"
    );
    assert!(
        text.contains("published:") && text.contains("delivered:"),
        "missing stats: {text}"
    );
    assert!(
        text.contains("(random)"),
        "generate flag not reflected in report: {text}"
    );
}
