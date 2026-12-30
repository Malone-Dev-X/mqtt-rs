#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Process-level Unix signal handling for the broker CLI.

use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Broker(Child);

impl Drop for Broker {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn wait_port(port: u16, broker: &mut Broker) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if TcpStream::connect(format!("127.0.0.1:{port}")).is_ok() {
            return;
        }
        assert!(
            broker.0.try_wait().unwrap().is_none(),
            "broker exited before listening"
        );
        assert!(Instant::now() < deadline, "broker port {port} not ready");
        std::thread::sleep(Duration::from_millis(30));
    }
}

#[test]
fn sigterm_requests_graceful_broker_shutdown() {
    let port = free_port();
    let mut broker = Broker(
        Command::new(env!("CARGO_BIN_EXE_mqtt"))
            .env("MQTT_LANG", "en")
            .env("NO_COLOR", "1")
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
    wait_port(port, &mut broker);
    let signalled = Command::new("kill")
        .args(["-TERM", &broker.0.id().to_string()])
        .status()
        .unwrap();
    assert!(signalled.success(), "kill -TERM failed");
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = broker.0.try_wait().unwrap() {
            assert!(status.success(), "broker exited uncleanly: {status}");
            return;
        }
        assert!(
            Instant::now() < deadline,
            "broker did not exit after SIGTERM"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}
