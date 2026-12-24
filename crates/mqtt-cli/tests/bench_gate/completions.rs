use super::{bench_uri, free_port, mqtt, spawn_broker, wait_port};
use std::io::Read;
use std::process::Child;
use std::time::{Duration, Instant};

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn assert_benchmark_finishes(qos: &str) -> std::io::Result<()> {
    let port = free_port();
    let _broker = Process(spawn_broker(port));
    wait_port(port);
    let mut benchmark = Process(
        mqtt()
            .args([
                "--quiet",
                "bench",
                "-u",
                &bench_uri(port),
                "--duration",
                "2",
                "--rate",
                "1000",
                "--qos",
                qos,
            ])
            .env("NO_COLOR", "1")
            .env("TERM", "dumb")
            .spawn()?,
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = benchmark.0.try_wait()? {
            break status;
        }
        assert!(Instant::now() < deadline, "QoS {qos} benchmark hung");
        std::thread::sleep(Duration::from_millis(10));
    };
    let mut stdout = String::new();
    let mut stderr = String::new();
    benchmark
        .0
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut stdout)?;
    benchmark
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)?;
    assert!(status.success(), "QoS {qos}: {stderr}");
    assert!(stderr.is_empty(), "{stderr}");
    let count = |key| {
        stdout
            .lines()
            .find_map(|line| line.strip_prefix(key))
            .and_then(|line| line.split_whitespace().next())
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or_else(|| panic!("missing {key}: {stdout}"))
    };
    assert!(count("published:") > 256, "{stdout}");
    assert!(count("delivered:") > 256, "{stdout}");
    assert_eq!(count("dropped:"), 0, "{stdout}");
    Ok(())
}

#[test]
fn qos1_benchmark_finishes_above_completion_channel_capacity() -> std::io::Result<()> {
    assert_benchmark_finishes("1")
}

#[test]
fn qos2_benchmark_finishes_above_completion_channel_capacity() -> std::io::Result<()> {
    assert_benchmark_finishes("2")
}
