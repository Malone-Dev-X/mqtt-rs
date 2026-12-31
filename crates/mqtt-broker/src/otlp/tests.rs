#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tracing_subscriber::layer::SubscriberExt;

use super::capture::OtlpLayer;
use super::http::OtlpClient;
use super::{PreparedOtlp, RuntimeInner, capture, encode, unix_nanos};
use crate::broker_shared::default_shared;
use crate::config::{BrokerConfig, OtlpConfig};
use crate::metrics::SnapshotRecorder;

#[derive(Clone, Debug)]
struct Recorded {
    path: String,
    headers: String,
    body: Vec<u8>,
    status: u16,
}

struct Collector {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<Recorded>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Collector {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve_collector_connection<S>(
    mut stream: S,
    stored: Arc<Mutex<Vec<Recorded>>>,
    failures: Arc<AtomicUsize>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 1024];
    let head_end = loop {
        let Ok(read) = stream.read(&mut chunk).await else {
            return;
        };
        if read == 0 {
            return;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(position) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
            break position + 4;
        }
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
        let Ok(read) = stream.read(&mut chunk).await else {
            return;
        };
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    let body = buffer[head_end..head_end + content_length].to_vec();
    let path = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("")
        .to_owned();
    let fail = failures
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
        .is_ok();
    let status = if fail { 500 } else { 200 };
    let reason = if fail { "Internal Server Error" } else { "OK" };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/x-protobuf\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.flush().await;
    stored.lock().unwrap().push(Recorded {
        path,
        headers: head,
        body,
        status,
    });
}

async fn spawn_collector(fail_first: usize) -> Collector {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let stored = Arc::clone(&requests);
    let failures = Arc::new(AtomicUsize::new(fail_first));
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let stored = Arc::clone(&stored);
            let failures = Arc::clone(&failures);
            tokio::spawn(serve_collector_connection(stream, stored, failures));
        }
    });
    Collector {
        addr,
        requests,
        task,
    }
}

fn test_tls_acceptor() -> tokio_rustls::TlsAcceptor {
    use rustls::pki_types::PrivateKeyDer;
    use rustls::pki_types::pem::PemObject;

    let certs = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("mqtt-py")
        .join("tests")
        .join("certs");
    let cert_pem = std::fs::read(certs.join("server.crt")).unwrap();
    let key_pem = std::fs::read(certs.join("server.key")).unwrap();
    let certs: Vec<_> = rustls::pki_types::CertificateDer::pem_slice_iter(&cert_pem)
        .collect::<Result<_, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(&key_pem).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    tokio_rustls::TlsAcceptor::from(Arc::new(config))
}

async fn spawn_tls_collector() -> Collector {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let stored = Arc::clone(&requests);
    let failures = Arc::new(AtomicUsize::new(0));
    let acceptor = test_tls_acceptor();
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let stored = Arc::clone(&stored);
            let failures = Arc::clone(&failures);
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                if let Ok(stream) = acceptor.accept(stream).await {
                    serve_collector_connection(stream, stored, failures).await;
                }
            });
        }
    });
    Collector {
        addr,
        requests,
        task,
    }
}

async fn wait_for_paths(collector: &Collector, expected: &[&str]) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let seen: Vec<String> = collector
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request.status == 200)
            .map(|request| request.path.clone())
            .collect();
        if expected
            .iter()
            .all(|path| seen.iter().any(|seen| seen == path))
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "missing OTLP paths: {expected:?}, saw {seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn config(endpoint: String, fail_headers: bool) -> OtlpConfig {
    OtlpConfig {
        endpoint,
        export_interval: Duration::from_millis(40),
        timeout: Duration::from_millis(400),
        headers: if fail_headers {
            BTreeMap::from([("x-api-key".to_owned(), "header-secret".to_owned())])
        } else {
            BTreeMap::new()
        },
        ..OtlpConfig::default()
    }
}

#[tokio::test]
async fn otlp_http_exports_metrics_logs_traces_and_headers_without_sensitive_fields() {
    let collector = spawn_collector(0).await;
    let recorder = SnapshotRecorder::new();
    let handle = recorder.clone();
    metrics::with_local_recorder(&recorder, || {
        metrics::counter!("mqtt_publish_recv_total", "qos" => "0").increment(2);
    });
    let shared = default_shared(BrokerConfig {
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    })
    .unwrap();
    shared.sys_messages_recv.store(7, Ordering::Relaxed);
    let cfg = config(format!("http://{}/base", collector.addr), true);
    assert!(!format!("{cfg:?}").contains("header-secret"));
    let prepared = PreparedOtlp::prepare(&cfg).unwrap();
    let runtime = prepared.start(Arc::clone(&shared), recorder);
    let layer = OtlpLayer::for_runtime(Arc::clone(&runtime.inner));
    let subscriber = tracing_subscriber::registry().with(layer);
    tracing::subscriber::with_default(subscriber, || {
        let span = tracing::info_span!("connection.test", client_id = "client-1");
        let _entered = span.enter();
        tracing::info!(
            client_id = "client-1",
            password = "topsecret",
            "connected event"
        );
        tracing::error!(error = "boom", "failed event");
    });
    wait_for_paths(
        &collector,
        &["/base/v1/metrics", "/base/v1/logs", "/base/v1/traces"],
    )
    .await;
    runtime.shutdown().await;

    let requests = collector.requests.lock().unwrap().clone();
    for request in &requests {
        assert_eq!(request.status, 200);
        assert!(
            request
                .headers
                .contains("Content-Type: application/x-protobuf")
        );
        assert!(request.headers.contains("x-api-key: header-secret"));
        assert!(!String::from_utf8_lossy(&request.body).contains("header-secret"));
        assert!(!String::from_utf8_lossy(&request.body).contains("topsecret"));
    }
    let metrics_body = &requests
        .iter()
        .find(|request| request.path == "/base/v1/metrics")
        .unwrap()
        .body;
    let metrics = ExportMetricsServiceRequest::decode(metrics_body.as_slice()).unwrap();
    let resource_metrics = &metrics.resource_metrics[0];
    let resource_names: Vec<_> = resource_metrics
        .resource
        .as_ref()
        .unwrap()
        .attributes
        .iter()
        .map(|kv| kv.key.as_str())
        .collect();
    assert!(resource_names.contains(&"service.name"));
    let metric_names: Vec<_> = resource_metrics.scope_metrics[0]
        .metrics
        .iter()
        .map(|metric| metric.name.as_str())
        .collect();
    assert!(metric_names.contains(&"mqtt_publish_recv_total"));
    assert!(metric_names.contains(&"mqtt_sys_connections"));
    assert!(metric_names.contains(&"mqtt_sys_messages_received_total"));
    let publish = resource_metrics.scope_metrics[0]
        .metrics
        .iter()
        .find(|metric| metric.name == "mqtt_publish_recv_total")
        .unwrap();
    let Some(opentelemetry_proto::tonic::metrics::v1::metric::Data::Sum(sum)) = &publish.data
    else {
        panic!("expected sum metric");
    };
    assert_eq!(sum.data_points.len(), 1);
    assert_eq!(sum.data_points[0].attributes[0].key, "qos");
    assert!(matches!(
        sum.data_points[0].value,
        Some(opentelemetry_proto::tonic::metrics::v1::number_data_point::Value::AsInt(2))
    ));

    let logs_body = &requests
        .iter()
        .find(|request| request.path == "/base/v1/logs")
        .unwrap()
        .body;
    let logs = ExportLogsServiceRequest::decode(logs_body.as_slice()).unwrap();
    let records = &logs.resource_logs[0].scope_logs[0].log_records;
    assert!(records.iter().any(|record| {
        let body = format!("{:?}", record.body);
        body.contains("connected event") || body.contains("failed event")
    }));
    assert!(records.iter().all(|record| {
        record
            .attributes
            .iter()
            .all(|attribute| attribute.key != "password")
    }));
    assert!(
        records
            .iter()
            .any(|record| record.event_name.contains("tests.rs"))
    );

    let traces_body = &requests
        .iter()
        .find(|request| request.path == "/base/v1/traces")
        .unwrap()
        .body;
    let traces = ExportTraceServiceRequest::decode(traces_body.as_slice()).unwrap();
    let spans = &traces.resource_spans[0].scope_spans[0].spans;
    assert!(spans.iter().any(|span| {
        span.name == "connection.test"
            && span.attributes.iter().any(|attribute| {
                attribute.key == "client_id"
                    && format!("{:?}", attribute.value).contains("client-1")
            })
    }));
    assert!(!shared.is_shutting_down());
    let _ = handle;
}

#[tokio::test]
async fn otlp_https_uses_configured_tls_ca() {
    let collector = spawn_tls_collector().await;
    let recorder = SnapshotRecorder::new();
    let shared = default_shared(BrokerConfig {
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    })
    .unwrap();
    let ca = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("mqtt-py")
        .join("tests")
        .join("certs")
        .join("ca.crt");
    let cfg = OtlpConfig {
        endpoint: format!("https://{}", collector.addr),
        tls_ca: Some(ca.to_string_lossy().into_owned()),
        metrics: true,
        logs: false,
        traces: false,
        ..config(String::new(), false)
    };
    let runtime = PreparedOtlp::prepare(&cfg)
        .unwrap()
        .start(Arc::clone(&shared), recorder);
    wait_for_paths(&collector, &["/v1/metrics"]).await;
    runtime.shutdown().await;
    let requests = collector.requests.lock().unwrap().clone();
    assert!(
        requests
            .iter()
            .any(|request| request.path == "/v1/metrics" && request.status == 200)
    );
    assert!(!shared.is_shutting_down());
}

#[tokio::test]
async fn otlp_export_failure_is_bounded_and_retried() {
    let collector = spawn_collector(1).await;
    let recorder = SnapshotRecorder::new();
    let shared = default_shared(BrokerConfig {
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    })
    .unwrap();
    let cfg = config(format!("http://{}", collector.addr), false);
    let runtime = PreparedOtlp::prepare(&cfg)
        .unwrap()
        .start(Arc::clone(&shared), recorder);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let requests = collector.requests.lock().unwrap().clone();
        if requests.iter().any(|request| request.status == 500)
            && requests
                .iter()
                .any(|request| request.status == 200 && request.path == "/v1/metrics")
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "collector retry did not occur"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!shared.is_shutting_down());
    tokio::time::timeout(Duration::from_secs(3), runtime.shutdown())
        .await
        .expect("shutdown must be bounded");
}

#[tokio::test]
async fn otlp_dead_collector_does_not_block_shutdown_or_broker_health() {
    let recorder = SnapshotRecorder::new();
    let shared = default_shared(BrokerConfig {
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    })
    .unwrap();
    let cfg = OtlpConfig {
        endpoint: "http://127.0.0.1:1".to_owned(),
        export_interval: Duration::from_millis(20),
        timeout: Duration::from_millis(100),
        ..OtlpConfig::default()
    };
    let runtime = PreparedOtlp::prepare(&cfg)
        .unwrap()
        .start(Arc::clone(&shared), recorder);
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(!shared.is_shutting_down());
    tokio::time::timeout(Duration::from_secs(2), runtime.shutdown())
        .await
        .expect("dead collector must not hang shutdown");
}

#[test]
fn otlp_encoder_and_client_helpers_cover_edge_cases() {
    let shared = default_shared(BrokerConfig {
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    })
    .unwrap();
    let recorder = SnapshotRecorder::new();
    let cfg = config("http://127.0.0.1:4318".to_owned(), false);
    let client = OtlpClient::new(&cfg).unwrap();
    let inner = RuntimeInner {
        config: cfg,
        recorder,
        shared,
        client,
        start_time: unix_nanos(),
        logs: Mutex::new(std::collections::VecDeque::new()),
        traces: Mutex::new(std::collections::VecDeque::new()),
    };
    let metrics = encode::metrics_request(&inner);
    assert_eq!(metrics.resource_metrics.len(), 1);
    let logs = encode::logs_request(&inner, Vec::new());
    assert_eq!(logs.resource_logs[0].scope_logs[0].log_records.len(), 0);
    let traces = encode::traces_request(&inner, Vec::new());
    assert_eq!(traces.resource_spans[0].scope_spans[0].spans.len(), 0);
    let inner = Arc::new(inner);
    capture::set_global(Arc::clone(&inner));
    capture::clear_global(&inner);
    assert!(
        capture::global_runtime().is_none_or(|current| !Arc::ptr_eq(&current, &inner)),
        "clearing must detach the matching global runtime"
    );
}

#[tokio::test]
async fn otlp_runtime_shutdown_and_drop_clear_global_capture() {
    for shutdown in [true, false] {
        let recorder = SnapshotRecorder::new();
        let shared = default_shared(BrokerConfig {
            allow_insecure_listener: true,
            ..BrokerConfig::default()
        })
        .unwrap();
        let cfg = OtlpConfig {
            endpoint: "http://127.0.0.1:1".to_owned(),
            export_interval: Duration::from_millis(20),
            timeout: Duration::from_millis(100),
            ..OtlpConfig::default()
        };
        let runtime = PreparedOtlp::prepare(&cfg)
            .unwrap()
            .start(Arc::clone(&shared), recorder);
        let inner = Arc::clone(&runtime.inner);
        if shutdown {
            runtime.shutdown().await;
        } else {
            drop(runtime);
        }
        assert!(
            capture::global_runtime().is_none_or(|current| !Arc::ptr_eq(&current, &inner)),
            "shutdown={shutdown} left the stopped runtime as the capture target"
        );
    }
}
