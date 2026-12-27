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

fn http_with_headers(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
) -> Option<(u16, String, String)> {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{port}")).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .ok()?;
    let mut request = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\n");
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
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

fn temp_file(label: &str, contents: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let path =
        std::env::temp_dir().join(format!("mqtt-cli-{label}-{}-{nanos}", std::process::id()));
    std::fs::write(&path, contents).unwrap();
    path
}

fn toml_path(path: &std::path::Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

fn cert_path(name: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("mqtt-py")
        .join("tests")
        .join("certs")
        .join(name)
}

#[test]
fn ops_token_from_cli_overrides_toml_and_protects_management() {
    let mqtt_port = free_port();
    let ops_port = free_port();
    let toml_token = temp_file("ops-token-toml", "toml-secret\n");
    let cli_token = temp_file("ops-token-cli", "  cli-secret  \n");
    let config = temp_file(
        "ops-token-config",
        &format!(
            "listeners = [\"mqtt://127.0.0.1:{mqtt_port}\"]\nops_listen = \"127.0.0.1:{ops_port}\"\nops_auth_token_file = \"{}\"\n",
            toml_path(&toml_token)
        ),
    );
    let mut child = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_mqtt"))
            .env("MQTT_LANG", "en")
            .env("NO_COLOR", "1")
            .args(["broker", "-q", "--config"])
            .arg(&config)
            .arg("--ops-auth-token-file")
            .arg(&cli_token)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Some((200, _, body)) = http_with_headers(
            ops_port,
            "GET",
            "/healthz",
            &[("Authorization", "Bearer cli-secret")],
        ) && body == "ok\n"
        {
            break;
        }
        assert!(child.0.try_wait().unwrap().is_none(), "broker exited");
        assert!(
            std::time::Instant::now() < deadline,
            "ops endpoint did not become ready"
        );
        std::thread::sleep(Duration::from_millis(30));
    }
    let denied = http(ops_port, "GET", "/healthz").unwrap();
    assert_eq!(denied.0, 401);
    let toml_auth = http_with_headers(
        ops_port,
        "GET",
        "/healthz",
        &[("Authorization", "Bearer toml-secret")],
    )
    .unwrap();
    assert_eq!(toml_auth.0, 401);
    let cli_auth = http_with_headers(
        ops_port,
        "GET",
        "/api/v1/clients",
        &[("Authorization", "Bearer cli-secret")],
    )
    .unwrap();
    assert_eq!(cli_auth.0, 200);
    assert!(cli_auth.2.contains("\"items\":[]"));
    drop(child);
    let _ = std::fs::remove_file(toml_token);
    let _ = std::fs::remove_file(cli_token);
    let _ = std::fs::remove_file(config);
}

#[test]
fn missing_or_malformed_ops_token_fails_before_mqtt_listener() {
    for token_contents in [None, Some(" \n\t")] {
        let mqtt_port = free_port();
        let ops_port = free_port();
        let token_path = std::env::temp_dir().join(format!(
            "mqtt-cli-missing-token-{}-{ops_port}",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&token_path);
        let token_arg = if let Some(contents) = token_contents {
            std::fs::write(&token_path, contents).unwrap();
            token_path.clone()
        } else {
            token_path.clone()
        };
        let config = temp_file(
            "ops-token-invalid",
            &format!(
                "listeners = [\"mqtt://127.0.0.1:{mqtt_port}\"]\nops_listen = \"127.0.0.1:{ops_port}\"\nops_auth_token_file = \"{}\"\n",
                toml_path(&token_arg)
            ),
        );
        let output = Command::new(env!("CARGO_BIN_EXE_mqtt"))
            .env("MQTT_LANG", "en")
            .env("NO_COLOR", "1")
            .args(["broker", "-q", "--config"])
            .arg(&config)
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert!(!output.stderr.is_empty());
        assert!(TcpStream::connect(format!("127.0.0.1:{mqtt_port}")).is_err());
        let _ = std::fs::remove_file(token_path);
        let _ = std::fs::remove_file(config);
    }
}

#[test]
fn invalid_ops_tls_material_fails_before_mqtt_listener() {
    let mqtt_port = free_port();
    let ops_port = free_port();
    let token = temp_file("ops-tls-token", "ops-secret\n");
    let bad_cert = temp_file("ops-bad-cert", "not a certificate");
    let config = temp_file(
        "ops-tls-invalid",
        &format!(
            "listeners = [\"mqtt://127.0.0.1:{mqtt_port}\"]\nops_listen = \"127.0.0.1:{ops_port}\"\nops_auth_token_file = \"{}\"\nops_tls_cert = \"{}\"\nops_tls_key = \"{}\"\n",
            toml_path(&token),
            toml_path(&bad_cert),
            toml_path(&cert_path("server.key"))
        ),
    );
    let output = Command::new(env!("CARGO_BIN_EXE_mqtt"))
        .env("MQTT_LANG", "en")
        .env("NO_COLOR", "1")
        .args(["broker", "-q", "--config"])
        .arg(&config)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(!output.stderr.is_empty());
    assert!(TcpStream::connect(format!("127.0.0.1:{mqtt_port}")).is_err());
    assert!(TcpStream::connect(format!("127.0.0.1:{ops_port}")).is_err());
    let _ = std::fs::remove_file(token);
    let _ = std::fs::remove_file(bad_cert);
    let _ = std::fs::remove_file(config);
}

#[test]
fn ops_https_with_token_starts_before_mqtt_listeners_and_serves_requests() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mqtt_port = free_port();
    let ops_port = free_port();
    let token = temp_file("ops-https-token", "https-secret\n");
    let config = temp_file(
        "ops-https-config",
        &format!(
            "listeners = [\"mqtt://127.0.0.1:{mqtt_port}\"]\nops_listen = \"127.0.0.1:{ops_port}\"\nops_auth_token_file = \"{}\"\nops_tls_cert = \"{}\"\nops_tls_key = \"{}\"\n",
            toml_path(&token),
            toml_path(&cert_path("server.crt")),
            toml_path(&cert_path("server.key"))
        ),
    );
    let mut child = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_mqtt"))
            .env("MQTT_LANG", "en")
            .env("NO_COLOR", "1")
            .args(["broker", "--config"])
            .arg(&config)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let ca = std::fs::read(cert_path("ca.crt")).unwrap();
    let uri = mqtt_transport::MqttUri::parse(&format!("mqtts://127.0.0.1:{ops_port}")).unwrap();
    let transport = mqtt_transport::TransportConfig {
        ca_pem: Some(ca),
        ..mqtt_transport::TransportConfig::default()
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let response = runtime.block_on(async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            match mqtt_transport::connect(&uri, &transport).await {
                Ok(mut stream) => {
                    stream
                        .write_all(
                            b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer https-secret\r\n\r\n",
                        )
                        .await
                        .unwrap();
                    let mut response = Vec::new();
                    let mut chunk = [0u8; 512];
                    loop {
                        match stream.read(&mut chunk).await {
                            Ok(0) | Err(_) => break,
                            Ok(read) => response.extend_from_slice(&chunk[..read]),
                        }
                    }
                    break String::from_utf8_lossy(&response).into_owned();
                }
                Err(_) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => panic!("HTTPS ops endpoint did not start: {error}"),
            }
        }
    });
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    assert!(response.ends_with("\r\n\r\nok\n"), "{response}");
    let _ = child.0.kill();
    let _ = child.0.wait();
    let mut stderr = String::new();
    child
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(
        stderr.contains(&format!("https://127.0.0.1:{ops_port} (ops)")),
        "https status missing from stderr: {stderr}"
    );
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if TcpListener::bind(("127.0.0.1", ops_port)).is_ok()
            && TcpListener::bind(("127.0.0.1", mqtt_port)).is_ok()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "ports were not released after shutdown"
        );
        std::thread::sleep(Duration::from_millis(30));
    }
    let _ = std::fs::remove_file(token);
    let _ = std::fs::remove_file(config);
}

#[test]
fn production_rejects_non_loopback_ops_without_token_and_tls_before_bind() {
    let auth_entry = mqtt_broker::auth_hash::new_auth_entry(
        "alice",
        "secret",
        mqtt_broker::auth_hash::AUTH_HASH_ITERATIONS,
    );
    let auth = temp_file("prod-auth", &format!("{{\"users\":[{auth_entry}]}}"));
    let acl = temp_file(
        "prod-acl",
        r##"{"principals":[{"principal":"alice","publish":["#"],"subscribe":["#"]}]}"##,
    );
    let token = temp_file("prod-ops-token", "prod-token\n");
    let cert = cert_path("server.crt");
    let key = cert_path("server.key");
    for (label, extra) in [
        ("missing-both", Vec::new()),
        (
            "missing-tls",
            vec![
                "--ops-auth-token-file".to_owned(),
                token.to_string_lossy().into_owned(),
            ],
        ),
        (
            "missing-token",
            vec![
                "--ops-tls-cert".to_owned(),
                cert.to_string_lossy().into_owned(),
                "--ops-tls-key".to_owned(),
                key.to_string_lossy().into_owned(),
            ],
        ),
    ] {
        let mqtt_port = free_port();
        let ops_port = free_port();
        let mut args: Vec<String> = vec![
            "broker".into(),
            "-q".into(),
            "--listen".into(),
            format!("mqtt://127.0.0.1:{mqtt_port}"),
            "--ops-listen".into(),
            format!("0.0.0.0:{ops_port}"),
            "--auth-file".into(),
            auth.to_string_lossy().into_owned(),
            "--acl-file".into(),
            acl.to_string_lossy().into_owned(),
            "--production".into(),
        ];
        args.extend(extra);
        let out = Command::new(env!("CARGO_BIN_EXE_mqtt"))
            .env("MQTT_LANG", "en")
            .env("NO_COLOR", "1")
            .args(&args)
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(2), "{label}");
        assert!(out.stdout.is_empty(), "{label}");
        assert!(!out.stderr.is_empty(), "{label}");
        assert!(
            TcpStream::connect(format!("127.0.0.1:{mqtt_port}")).is_err(),
            "{label}"
        );
        assert!(
            TcpStream::connect(format!("127.0.0.1:{ops_port}")).is_err(),
            "{label}"
        );
    }
    let _ = std::fs::remove_file(auth);
    let _ = std::fs::remove_file(acl);
    let _ = std::fs::remove_file(token);
}
