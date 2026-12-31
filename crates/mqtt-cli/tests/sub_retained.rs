//! Regression: `mqtt sub` must drain events while waiting for SUBACK.
//!
//! Run with `cargo test -p rs-mqtt-cli --test sub_retained`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use mqtt_client::{Client, ClientConfig, ClientEvent};
use mqtt_proto::QoS;

struct Broker(Child);

impl Drop for Broker {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn spawn_broker(port: u16) -> Broker {
    let mut broker = Broker(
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
            .unwrap(),
    );
    for _ in 0..100 {
        if TcpStream::connect(format!("127.0.0.1:{port}")).is_ok() {
            return broker;
        }
        assert!(
            broker.0.try_wait().unwrap().is_none(),
            "broker exited before listening on port {port}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("broker on port {port} not ready");
}

fn publish_retained(uri: &str, prefix: &str, count: usize) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (client, mut events) = Client::connect(ClientConfig::new(uri, "retained-seed"))
            .await
            .unwrap();
        loop {
            if matches!(events.recv().await, Some(ClientEvent::Connected)) {
                break;
            }
        }
        for index in 0..count {
            client
                .publish(
                    format!("{prefix}/{index}"),
                    format!("payload-{index}"),
                    QoS::AtLeastOnce,
                    true,
                )
                .await
                .unwrap();
            loop {
                match events.recv().await {
                    Some(ClientEvent::Published {
                        packet_id: Some(_), ..
                    }) => break,
                    Some(_) => {}
                    None => panic!("event stream closed while seeding retained messages"),
                }
            }
        }
        client.disconnect().await;
    });
}

#[test]
fn sub_drains_more_retained_messages_than_event_queue_capacity() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let _broker = spawn_broker(port);
    let uri = format!("mqtt://127.0.0.1:{port}");
    let count = 300;
    publish_retained(&uri, "sub-retained", count);

    let started = Instant::now();
    let output = Command::new(env!("CARGO_BIN_EXE_mqtt"))
        .env("MQTT_LANG", "en")
        .env("NO_COLOR", "1")
        .args([
            "sub",
            "-u",
            &uri,
            "--count",
            &count.to_string(),
            "--timeout",
            "5",
            "sub-retained/+",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<_> = stdout.lines().collect();
    assert_eq!(lines.len(), count);
    for index in 0..count {
        assert!(
            lines
                .iter()
                .any(|line| line.contains(&format!("sub-retained/{index}"))
                    && line.contains(&format!("payload-{index}"))),
            "missing retained message {index}"
        );
    }
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "subscription stalled for {:?}",
        started.elapsed()
    );
}

#[test]
fn bench_subscriber_drains_retained_burst_before_ready() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let _broker = spawn_broker(port);
    let uri = format!("mqtt://127.0.0.1:{port}");
    publish_retained(&uri, "bench/w0", 300);

    let started = Instant::now();
    let output = Command::new(env!("CARGO_BIN_EXE_mqtt"))
        .env("MQTT_LANG", "en")
        .env("NO_COLOR", "1")
        .args([
            "bench",
            "--quiet",
            "-u",
            &uri,
            "--connections",
            "1",
            "--subscribers",
            "1",
            "--rate",
            "0",
            "--duration",
            "1",
            "--generate",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("verified_connections: 2"), "{stdout}");
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "bench subscriber stalled for {:?}",
        started.elapsed()
    );
}
