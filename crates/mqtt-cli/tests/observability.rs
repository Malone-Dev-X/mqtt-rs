#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Real CLI broker native OTLP/HTTP export and startup validation tests.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[derive(Clone, Debug)]
struct Recorded {
    path: String,
    headers: String,
    body: Vec<u8>,
}

struct Collector {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<Recorded>>>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for Collector {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn spawn_collector() -> Collector {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let stored = Arc::clone(&requests);
    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop);
    let thread = std::thread::spawn(move || {
        while !stop_flag.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                    let mut buffer = Vec::new();
                    let mut chunk = [0u8; 1024];
                    let head_end = loop {
                        let Ok(read) = stream.read(&mut chunk) else {
                            break None;
                        };
                        if read == 0 {
                            break None;
                        }
                        buffer.extend_from_slice(&chunk[..read]);
                        if let Some(position) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
                            break Some(position + 4);
                        }
                    };
                    let Some(head_end) = head_end else {
                        continue;
                    };
                    let head = String::from_utf8_lossy(&buffer[..head_end - 4]).into_owned();
                    let content_length = head
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    while buffer.len() < head_end + content_length {
                        let Ok(read) = stream.read(&mut chunk) else {
                            break;
                        };
                        if read == 0 {
                            break;
                        }
                        buffer.extend_from_slice(&chunk[..read]);
                    }
                    let body =
                        buffer[head_end..buffer.len().min(head_end + content_length)].to_vec();
                    let path = head
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("")
                        .to_owned();
                    let _ = stream.write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                    let _ = stream.flush();
                    stored.lock().unwrap().push(Recorded {
                        path,
                        headers: head,
                        body,
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    });
    Collector {
        addr,
        requests,
        stop,
        thread: Some(thread),
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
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

fn temp_file(label: &str, contents: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let path = std::env::temp_dir().join(format!(
        "mqtt-cli-otlp-{label}-{}-{nanos}.toml",
        std::process::id()
    ));
    std::fs::write(&path, contents).unwrap();
    path
}

fn toml_path(path: &std::path::Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

fn mqtt_command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mqtt"));
    command
        .env("MQTT_LANG", "en")
        .env("NO_COLOR", "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

fn pub_message(uri: &str, topic: &str) -> std::process::Output {
    mqtt_command()
        .args([
            "pub",
            "-q",
            "-u",
            uri,
            "--connect-timeout",
            "3",
            topic,
            "hello",
        ])
        .output()
        .unwrap()
}

#[test]
fn native_otlp_exports_real_broker_metrics_logs_traces_and_headers() {
    let collector = spawn_collector();
    let mqtt_port = free_port();
    let config = temp_file(
        "export",
        &format!(
            "listeners = [\"mqtt://127.0.0.1:{mqtt_port}\"]\n\n[otlp]\nendpoint = \"http://{}\"\nservice_name = \"cli-otlp-service\"\nexport_interval = {{ secs = 0, nanos = 100000000 }}\ntimeout = {{ secs = 1, nanos = 0 }}\nheaders = {{ \"x-test-header\" = \"cli-header-value\" }}\n",
            collector.addr
        ),
    );
    let mut child = ChildGuard(
        mqtt_command()
            .args(["broker", "-q", "--config"])
            .arg(&config)
            .spawn()
            .unwrap(),
    );
    wait_port(mqtt_port, &mut child);
    let uri = format!("mqtt://127.0.0.1:{mqtt_port}");
    let output = pub_message(&uri, "otlp/test");
    assert!(
        output.status.success(),
        "publish failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let requests = collector.requests.lock().unwrap().clone();
        let paths: Vec<String> = requests
            .iter()
            .map(|request| request.path.clone())
            .collect();
        let has_paths = ["/v1/metrics", "/v1/logs", "/v1/traces"]
            .iter()
            .all(|expected| paths.iter().any(|path| path == expected));
        let has_publish_metric = requests.iter().any(|request| {
            request.path == "/v1/metrics"
                && request
                    .body
                    .windows(b"mqtt_publish_recv_total".len())
                    .any(|window| window == b"mqtt_publish_recv_total")
        });
        let has_connection_span = requests.iter().any(|request| {
            request.path == "/v1/traces"
                && request
                    .body
                    .windows(b"mqtt.connection".len())
                    .any(|window| window == b"mqtt.connection")
        });
        if has_paths && has_publish_metric && has_connection_span {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "OTLP evidence incomplete, saw {paths:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let requests = collector.requests.lock().unwrap().clone();
    for request in &requests {
        assert!(
            request
                .headers
                .contains("Content-Type: application/x-protobuf")
        );
        assert!(request.headers.contains("x-test-header: cli-header-value"));
        assert!(
            request
                .body
                .windows(b"cli-otlp-service".len())
                .any(|window| window == b"cli-otlp-service")
        );
    }
    let metrics: Vec<&Recorded> = requests
        .iter()
        .filter(|request| request.path == "/v1/metrics")
        .collect();
    assert!(metrics.iter().any(|request| {
        request
            .body
            .windows(b"mqtt_publish_recv_total".len())
            .any(|w| w == b"mqtt_publish_recv_total")
    }));
    assert!(metrics.iter().any(|request| {
        request
            .body
            .windows(b"mqtt_sys_connections".len())
            .any(|w| w == b"mqtt_sys_connections")
    }));
    let logs: Vec<&Recorded> = requests
        .iter()
        .filter(|request| request.path == "/v1/logs")
        .collect();
    assert!(logs.iter().any(|request| !request.body.is_empty()));
    let traces: Vec<&Recorded> = requests
        .iter()
        .filter(|request| request.path == "/v1/traces")
        .collect();
    assert!(traces.iter().any(|request| {
        request
            .body
            .windows(b"mqtt.connection".len())
            .any(|w| w == b"mqtt.connection")
    }));
    drop(child);
    let _ = std::fs::remove_file(config);
}

#[test]
fn otlp_exports_ops_request_spans_and_reload_log_events() {
    let collector = spawn_collector();
    let mqtt_port = free_port();
    let ops_port = free_port();
    let acl = temp_file("events-acl", r#"{"principals":[]}"#);
    let config_text = || {
        format!(
            "listeners = [\"mqtt://127.0.0.1:{mqtt_port}\"]\nacl_file = \"{}\"\nops_listen = \"127.0.0.1:{ops_port}\"\n\n[otlp]\nendpoint = \"http://{}\"\nservice_name = \"cli-otlp-events\"\nexport_interval = {{ secs = 0, nanos = 100000000 }}\ntimeout = {{ secs = 1, nanos = 0 }}\n",
            toml_path(&acl),
            collector.addr
        )
    };
    let config = temp_file("events", &config_text());
    let mut child = ChildGuard(
        mqtt_command()
            .env_remove("RUST_LOG")
            .args(["broker", "-q", "--config"])
            .arg(&config)
            .spawn()
            .unwrap(),
    );
    wait_port(mqtt_port, &mut child);
    wait_port(ops_port, &mut child);

    let mut stream = TcpStream::connect(format!("127.0.0.1:{ops_port}")).unwrap();
    stream
        .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");

    // Change a hot-reloadable dependency so reload succeeds regardless of
    // whether the first watcher poll ran before this write.
    std::fs::write(&acl, r#"{"groups":[]}"#).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let requests = collector.requests.lock().unwrap().clone();
        let has_ops_span = requests.iter().any(|request| {
            request.path == "/v1/traces"
                && request
                    .body
                    .windows(b"ops.request".len())
                    .any(|window| window == b"ops.request")
        });
        let has_reload_log = requests.iter().any(|request| {
            request.path == "/v1/logs"
                && request
                    .body
                    .windows(b"Broker configuration reloaded".len())
                    .any(|window| window == b"Broker configuration reloaded")
        });
        if has_ops_span && has_reload_log {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "expected ops.request span and reload log event, saw {requests:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    std::fs::write(&config, "{invalid toml").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let requests = collector.requests.lock().unwrap().clone();
        let has_rejected_log = requests.iter().any(|request| {
            request.path == "/v1/logs"
                && request
                    .body
                    .windows(b"Reload configuration is invalid".len())
                    .any(|window| window == b"Reload configuration is invalid")
        });
        if has_rejected_log {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "expected rejected reload log event, saw {requests:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    drop(child);
    let _ = std::fs::remove_file(config);
    let _ = std::fs::remove_file(acl);
}

#[test]
fn absent_otlp_config_does_not_open_export_connections() {
    let collector = spawn_collector();
    let mqtt_port = free_port();
    let config = temp_file(
        "disabled",
        &format!("listeners = [\"mqtt://127.0.0.1:{mqtt_port}\"]\n"),
    );
    let mut child = ChildGuard(
        mqtt_command()
            .args(["broker", "-q", "--config"])
            .arg(&config)
            .spawn()
            .unwrap(),
    );
    wait_port(mqtt_port, &mut child);
    let output = pub_message(&format!("mqtt://127.0.0.1:{mqtt_port}"), "otlp/off");
    assert!(output.status.success());
    std::thread::sleep(Duration::from_millis(500));
    assert!(collector.requests.lock().unwrap().is_empty());
    drop(child);
    let _ = std::fs::remove_file(config);
}

#[test]
fn invalid_otlp_configuration_fails_before_listener_bind() {
    for (label, otlp) in [
        (
            "endpoint",
            "endpoint = \"ftp://127.0.0.1:4318\"\n".to_owned(),
        ),
        (
            "no-signals",
            "endpoint = \"http://127.0.0.1:4318\"\nmetrics = false\nlogs = false\ntraces = false\n"
                .to_owned(),
        ),
        (
            "bad-header",
            "endpoint = \"http://127.0.0.1:4318\"\nheaders = { \"content-length\" = \"1\" }\n"
                .to_owned(),
        ),
    ] {
        let mqtt_port = free_port();
        let config = temp_file(
            label,
            &format!("listeners = [\"mqtt://127.0.0.1:{mqtt_port}\"]\n\n[otlp]\n{otlp}"),
        );
        let output = mqtt_command()
            .args(["broker", "-q", "--config"])
            .arg(&config)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{label}");
        assert!(output.stdout.is_empty());
        assert!(!output.stderr.is_empty());
        assert!(TcpStream::connect(format!("127.0.0.1:{mqtt_port}")).is_err());
        let _ = std::fs::remove_file(config);
    }

    for scheme in ["https", "http"] {
        let mqtt_port = free_port();
        let bad_ca = temp_file("bad-ca", "not a certificate");
        let config = temp_file(
            "ca",
            &format!(
                "listeners = [\"mqtt://127.0.0.1:{mqtt_port}\"]\n\n[otlp]\nendpoint = \"{scheme}://127.0.0.1:4318\"\ntls_ca = \"{}\"\n",
                toml_path(&bad_ca)
            ),
        );
        let output = mqtt_command()
            .args(["broker", "-q", "--config"])
            .arg(&config)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{scheme}");
        assert!(output.stdout.is_empty(), "{scheme}");
        assert!(!output.stderr.is_empty(), "{scheme}");
        assert!(
            TcpStream::connect(format!("127.0.0.1:{mqtt_port}")).is_err(),
            "{scheme}"
        );
        let _ = std::fs::remove_file(bad_ca);
        let _ = std::fs::remove_file(config);
    }
}
