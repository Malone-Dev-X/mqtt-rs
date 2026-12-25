#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Real CLI broker operations HTTP endpoint behavior.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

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

fn http(port: u16, method: &str, path: &str) -> Option<(u16, String, String)> {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}")).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .ok()?;
    let request = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\n\r\n");
    stream.write_all(request.as_bytes()).ok()?;
    let mut bytes = Vec::new();
    stream.read_to_end(&mut bytes).ok()?;
    let text = String::from_utf8_lossy(&bytes).into_owned();
    let (head, body) = text.split_once("\r\n\r\n")?;
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())?;
    Some((status, head.to_owned(), body.to_owned()))
}

fn wait_health(port: u16, child: &mut ChildGuard) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some((200, _, body)) = http(port, "GET", "/healthz")
            && body == "ok\n"
        {
            return;
        }
        assert!(child.0.try_wait().unwrap().is_none(), "broker exited");
        assert!(
            Instant::now() < deadline,
            "ops endpoint did not become ready"
        );
        std::thread::sleep(Duration::from_millis(30));
    }
}

fn metric_value(body: &str, sample: &str) -> Option<u64> {
    body.lines().find_map(|line| {
        let (name, value) = line.split_once(' ')?;
        (name == sample).then(|| value.parse().ok())?
    })
}

fn wait_for_metrics(port: u16, child: &mut ChildGuard) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some((200, _, body)) = http(port, "GET", "/metrics") {
            let published = metric_value(&body, "mqtt_publish_recv_total{qos=\"0\"}").unwrap_or(0);
            let received = metric_value(&body, "mqtt_sys_messages_received_total").unwrap_or(0);
            let bytes = metric_value(&body, "mqtt_sys_bytes_received_total").unwrap_or(0);
            if published >= 1 && received >= 1 && bytes >= 1 {
                return body;
            }
        }
        assert!(child.0.try_wait().unwrap().is_none(), "broker exited");
        assert!(
            Instant::now() < deadline,
            "published broker metrics did not appear"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn ops_endpoint_serves_health_and_live_prometheus_metrics_without_metrics_flag() {
    let mqtt_port = free_port();
    let ops_port = free_port();
    let mqtt_uri = format!("mqtt://127.0.0.1:{mqtt_port}");
    let ops_addr: SocketAddr = format!("127.0.0.1:{ops_port}").parse().unwrap();
    let mut child = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_mqtt"))
            .env("MQTT_LANG", "en")
            .env("NO_COLOR", "1")
            .args([
                "broker",
                "-q",
                "--listen",
                &mqtt_uri,
                "--ops-listen",
                &ops_addr.to_string(),
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    wait_health(ops_port, &mut child);

    let (status, headers, body) = http(ops_port, "GET", "/readyz").unwrap();
    assert_eq!(status, 200);
    assert_eq!(body, "ok\n");
    assert!(headers.contains("Content-Length: 3"));
    assert!(headers.contains("Connection: close"));

    let publish = Command::new(env!("CARGO_BIN_EXE_mqtt"))
        .env("MQTT_LANG", "en")
        .env("NO_COLOR", "1")
        .args([
            "pub",
            "-q",
            "-u",
            &mqtt_uri,
            "--connect-timeout",
            "3",
            "ops/test",
            "hello",
        ])
        .output()
        .unwrap();
    assert!(
        publish.status.success(),
        "publish failed: {}",
        String::from_utf8_lossy(&publish.stderr)
    );

    let metrics = wait_for_metrics(ops_port, &mut child);
    assert!(metrics.contains("mqtt_sys_connections "));
    assert!(metrics.contains("# TYPE mqtt_publish_recv_total counter\n"));
    assert!(metrics.contains("mqtt_sys_bytes_received_total 5\n"));
    let (status, headers, _) = http(ops_port, "GET", "/metrics").unwrap();
    assert_eq!(status, 200);
    assert!(headers.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8"));
    let (status, headers, body) = http(ops_port, "HEAD", "/metrics").unwrap();
    assert_eq!(status, 200);
    assert!(headers.contains("Content-Length:"));
    assert!(body.is_empty());

    let (status, _, _) = http(ops_port, "GET", "/missing").unwrap();
    assert_eq!(status, 404);
    let (status, headers, _) = http(ops_port, "POST", "/metrics").unwrap();
    assert_eq!(status, 405);
    assert!(headers.contains("Allow: GET, HEAD"));
}

#[test]
fn ops_bind_failure_exits_before_mqtt_listener_serves() {
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let ops_addr = occupied.local_addr().unwrap();
    let mqtt_port = free_port();
    let mut child = Command::new(env!("CARGO_BIN_EXE_mqtt"))
        .env("MQTT_LANG", "en")
        .env("NO_COLOR", "1")
        .args([
            "broker",
            "-q",
            "--listen",
            &format!("mqtt://127.0.0.1:{mqtt_port}"),
            "--ops-listen",
            &ops_addr.to_string(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(!status.success());
            break;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("broker did not fail after ops bind error");
        }
        std::thread::sleep(Duration::from_millis(30));
    }
    let mut stdout = String::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut stdout)
        .unwrap();
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(stdout.is_empty(), "stdout must stay empty");
    assert!(!stderr.is_empty(), "bind failure diagnostic expected");
    assert!(
        TcpStream::connect(format!("127.0.0.1:{mqtt_port}")).is_err(),
        "MQTT listener must not start when ops bind fails"
    );
}

#[test]
fn toml_ops_listen_enables_endpoint_without_cli_flag() {
    let mqtt_port = free_port();
    let ops_port = free_port();
    let config = std::env::temp_dir().join(format!(
        "mqtt-cli-ops-{}-{ops_port}.toml",
        std::process::id()
    ));
    std::fs::write(
        &config,
        format!(
            "listeners = [\"mqtt://127.0.0.1:{mqtt_port}\"]\nops_listen = \"127.0.0.1:{ops_port}\"\n"
        ),
    )
    .unwrap();
    let mut child = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_mqtt"))
            .env("MQTT_LANG", "en")
            .env("NO_COLOR", "1")
            .args(["broker", "-q", "--config"])
            .arg(&config)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    wait_health(ops_port, &mut child);
    let (status, _, body) = http(ops_port, "GET", "/healthz").unwrap();
    assert_eq!(status, 200);
    assert_eq!(body, "ok\n");
    drop(child);
    let _ = std::fs::remove_file(config);
}

#[test]
fn invalid_ops_listen_address_is_usage_error() {
    let out = Command::new(env!("CARGO_BIN_EXE_mqtt"))
        .env("MQTT_LANG", "en")
        .env("NO_COLOR", "1")
        .args(["broker", "--ops-listen", "not-an-address"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(out.stdout.is_empty());
    assert!(!out.stderr.is_empty());
}
