//! Benchmark topology follows the requested subscriber count.

use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct ChildGuard(Child);

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn report(
    subscribers: Option<&str>,
    fanout: Option<&str>,
    progress: Option<&std::path::Path>,
    rate: &str,
    duration: &str,
) -> TestResult<String> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let address = listener.local_addr()?;
    drop(listener);
    let uri = format!("mqtt://{address}");
    let mut broker = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_mqtt"))
            .args(["broker", "--quiet", "--listen", &uri])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?,
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while TcpStream::connect(address).is_err() {
        assert!(broker.0.try_wait()?.is_none(), "broker exited");
        assert!(Instant::now() < deadline, "broker did not listen");
        std::thread::sleep(Duration::from_millis(20));
    }
    let mut command = Command::new(env!("CARGO_BIN_EXE_mqtt"));
    command.env("MQTT_LANG", "en").env("NO_COLOR", "1").args([
        "bench",
        "--quiet",
        "-u",
        &uri,
        "--connections",
        "2",
        "--duration",
        duration,
        "--rate",
        rate,
    ]);
    if let Some(count) = subscribers {
        command.args(["--subscribers", count]);
    }
    if let Some(count) = fanout {
        command.args(["--fanout", count]);
    }
    if let Some(path) = progress {
        command.arg("--progress-file").arg(path);
    }
    let output = command.output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(String::from_utf8(output.stdout)?)
}

fn field<'a>(report: &'a str, prefix: &str) -> TestResult<Vec<&'a str>> {
    Ok(report
        .lines()
        .find(|line| line.starts_with(prefix))
        .ok_or("benchmark report field missing")?
        .split_whitespace()
        .collect())
}

#[tokio::test]
async fn late_publisher_keeps_subscriber_alive_until_its_last_delivery() -> TestResult {
    use tokio::net::{TcpListener, TcpStream};

    let shared = mqtt_broker::default_shared(mqtt_broker::BrokerConfig {
        allow_insecure_listener: true,
        ..mqtt_broker::BrokerConfig::default()
    })?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let broker = tokio::spawn(mqtt_broker::accept_loop(listener, shared.clone()));
    let proxy = TcpListener::bind("127.0.0.1:0").await?;
    let uri = format!("mqtt://{}", proxy.local_addr()?);
    let mut command = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_mqtt"))
            .env("MQTT_LANG", "en")
            .env("NO_COLOR", "1")
            .args([
                "bench",
                "--quiet",
                "-u",
                &uri,
                "--connections",
                "2",
                "--subscribers",
                "1",
                "--duration",
                "1",
                "--rate",
                "20",
            ])
            .stdout(Stdio::piped())
            .spawn()?,
    );
    let mut relays = tokio::task::JoinSet::new();
    let result = tokio::time::timeout(Duration::from_secs(12), async {
        for index in 0..3 {
            let (mut downstream, _) = proxy.accept().await?;
            if index == 0 {
                // Withhold the subscriber handshake beyond the former fixed delay.
                assert!(
                    tokio::time::timeout(Duration::from_millis(800), proxy.accept())
                        .await
                        .is_err(),
                    "publisher connected before SUBACK"
                );
            }
            relays.spawn(async move {
                // Only the last publisher starts beyond the old subscriber deadline.
                if index == 2 {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
                let mut upstream = TcpStream::connect(address).await?;
                tokio::io::copy_bidirectional(&mut downstream, &mut upstream).await
            });
        }
        while command.0.try_wait()?.is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        TestResult::Ok(())
    })
    .await;
    relays.shutdown().await;
    shared.request_shutdown();
    tokio::time::timeout(Duration::from_secs(3), broker).await???;
    result??;
    assert!(command.0.wait()?.success());
    let report = std::io::read_to_string(command.0.stdout.take().ok_or("missing bench output")?)?;
    let count = |key| -> TestResult<u64> { Ok(field(&report, key)?[1].parse()?) };
    assert_eq!(count("dropped:")?, 0);
    let published = count("published:")?;
    assert!(published > 9, "both publishers must have sent messages");
    assert_eq!(count("delivered:")?, published, "{report}");
    Ok(())
}

#[test]
fn explicit_subscriber_count_controls_actual_benchmark_topology() -> TestResult {
    let output = report(Some("1"), None, None, "60", "1")?;
    assert_eq!(
        field(&output, "subscribers:")?,
        ["subscribers:", "1", "(actual:", "1)"]
    );
    assert_eq!(field(&output, "fanout:")?, ["fanout:", "1"]);
    Ok(())
}

#[test]
fn omitted_subscriber_count_and_fanout_default_to_publisher_count() -> TestResult {
    let output = report(None, None, None, "60", "1")?;
    assert_eq!(
        field(&output, "subscribers:")?,
        ["subscribers:", "2", "(actual:", "2)"]
    );
    assert_eq!(field(&output, "fanout:")?, ["fanout:", "2"]);
    Ok(())
}

#[test]
fn progress_snapshot_preserves_ready_topology_and_live_counters() -> TestResult {
    let path =
        std::env::temp_dir().join(format!("mqtt-bench-progress-{}.json", std::process::id()));
    let output = report(Some("1"), None, Some(&path), "1", "2")?;
    let progress: serde_json::Value = serde_json::from_slice(&std::fs::read(&path)?)?;
    std::fs::remove_file(path)?;
    assert_eq!(progress["publishers_ready"], 2);
    assert_eq!(progress["subscribers_ready"], 1);
    assert_eq!(progress["dropped"], 0);
    // Only the one-second tick is due before the exclusive two-second deadline.
    assert_eq!(progress["published"], 1);
    assert_eq!(progress["delivered"], 1);
    assert!(
        progress["elapsed_ms"]
            .as_u64()
            .ok_or("elapsed_ms missing")?
            >= 1000
    );
    assert_eq!(
        progress["published"].to_string(),
        field(&output, "published:")?[1]
    );
    assert_eq!(
        progress["delivered"].to_string(),
        field(&output, "delivered:")?[1]
    );
    Ok(())
}

#[test]
fn fanout_only_selects_subscriber_count_and_reports_matching_expected() -> TestResult {
    let output = report(None, Some("1"), None, "20", "1")?;
    assert_eq!(
        field(&output, "subscribers:")?,
        ["subscribers:", "1", "(actual:", "1)"]
    );
    assert_eq!(field(&output, "fanout:")?, ["fanout:", "1"]);
    let published: u64 = field(&output, "published:")?[1].parse()?;
    let delivered_line = output
        .lines()
        .find(|line| line.starts_with("delivered:"))
        .ok_or("delivered line missing")?;
    assert!(
        delivered_line.contains(&format!("of {published} expected")),
        "expected must use one subscriber: {delivered_line}"
    );
    Ok(())
}

#[test]
fn mismatched_subscribers_and_fanout_are_rejected_before_connecting() -> TestResult {
    for processes in ["1", "2"] {
        let out = Command::new(env!("CARGO_BIN_EXE_mqtt"))
            .env("MQTT_LANG", "en")
            .env("NO_COLOR", "1")
            .args([
                "bench",
                "--quiet",
                "-u",
                "mqtt://127.0.0.1:1",
                "--connections",
                "2",
                "--subscribers",
                "2",
                "--fanout",
                "3",
                "--processes",
                processes,
                "--duration",
                "1",
                "--rate",
                "1",
            ])
            .output()?;
        assert_eq!(out.status.code(), Some(2), "processes {processes}");
        assert!(out.stdout.is_empty(), "stdout must stay empty");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("--fanout") && stderr.contains("--subscribers"),
            "diagnostic names both options: {stderr}"
        );
    }
    Ok(())
}
