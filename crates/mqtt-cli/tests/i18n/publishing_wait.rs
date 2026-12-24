use super::text;
use std::io::{Read, Write};
use std::process::{Child, Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant};

#[path = "publishing_wait/deadline.rs"]
mod deadline;
#[path = "publishing_wait/reconnect.rs"]
mod reconnect;
#[path = "publishing_wait/rejection.rs"]
mod rejection;

struct Publisher(Child);

#[test]
fn sub_restores_filter_after_reconnect() -> Result<(), Box<dyn std::error::Error>> {
    subscription_scenario(false)
}

#[test]
fn bench_propagates_subscription_rejection() -> Result<(), Box<dyn std::error::Error>> {
    subscription_scenario(true)
}

fn subscription_scenario(bench: bool) -> Result<(), Box<dyn std::error::Error>> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    let uri = format!("mqtt://{}", listener.local_addr()?);
    let server = thread::spawn(move || -> std::io::Result<()> {
        for attempt in 0..2 {
            let mut stream = accept(&listener)?;
            read_packet(&mut stream)?;
            stream.write_all(&[32, 2, 0, 0])?;
            let req = read_packet(&mut stream)?;
            assert_eq!(req[0], 0x82);
            stream.write_all(&[144, 3, req[2], req[3], if bench { 128 } else { 0 }])?;
            if bench {
                break;
            }
            if attempt == 1 {
                stream.write_all(b"\x30\x05\x00\x01tok")?;
            }
        }
        Ok(())
    });
    let args = if bench {
        vec!["bench", "--duration", "1", "-u", &uri]
    } else {
        vec!["sub", "t", "--count", "1", "--timeout", "3", "-u", &uri]
    };
    let output = run_bounded(&args, Duration::from_secs(7))?;
    server.join().map_err(|_| "subscription peer failed")??;
    if bench {
        assert_eq!(output.status.code(), Some(4));
    } else {
        assert!(output.status.success() && String::from_utf8_lossy(&output.stdout).contains("ok"));
    }
    Ok(())
}

impl Drop for Publisher {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn read_packet(stream: &mut std::net::TcpStream) -> std::io::Result<Vec<u8>> {
    let mut packet = vec![0; 1];
    stream.read_exact(&mut packet)?;
    let mut multiplier = 1usize;
    let mut remaining = 0usize;
    loop {
        let mut byte = [0];
        stream.read_exact(&mut byte)?;
        packet.push(byte[0]);
        remaining += usize::from(byte[0] & 0x7f) * multiplier;
        if byte[0] & 0x80 == 0 {
            break;
        }
        multiplier *= 128;
        if multiplier > 128 * 128 * 128 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid remaining length",
            ));
        }
    }
    let start = packet.len();
    packet.resize(start + remaining, 0);
    stream.read_exact(&mut packet[start..])?;
    Ok(packet)
}

fn accept(listener: &std::net::TcpListener) -> std::io::Result<std::net::TcpStream> {
    listener.set_nonblocking(true)?;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false)?;
                stream.set_read_timeout(Some(Duration::from_secs(5)))?;
                return Ok(stream);
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                if Instant::now() >= deadline {
                    return Err(std::io::ErrorKind::TimedOut.into());
                }
                thread::sleep(Duration::from_millis(10));
            }
            Err(error) => return Err(error),
        }
    }
}

fn run_bounded(args: &[&str], limit: Duration) -> std::io::Result<Output> {
    let mut publisher = Publisher(
        Command::new(env!("CARGO_BIN_EXE_mqtt"))
            .args(args)
            .env("NO_COLOR", "1")
            .env("TERM", "dumb")
            .env(
                "MQTT_CLI_HOME",
                std::env::temp_dir().join(format!("mqtt-wait-policy-{}.toml", std::process::id())),
            )
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?,
    );
    let deadline = Instant::now() + limit;
    loop {
        if let Some(status) = publisher.0.try_wait()? {
            let mut stdout = Vec::new();
            let mut stderr = Vec::new();
            if let Some(mut stream) = publisher.0.stdout.take() {
                stream.read_to_end(&mut stdout)?;
            }
            if let Some(mut stream) = publisher.0.stderr.take() {
                stream.read_to_end(&mut stderr)?;
            }
            return Ok(Output {
                status,
                stdout,
                stderr,
            });
        }
        assert!(
            Instant::now() < deadline,
            "CLI exceeded its test deadline: {args:?}"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn missing_ack_after_disconnect_fails_with_connection_exit_code() -> std::io::Result<()> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let uri = format!("mqtt://{}", listener.local_addr()?);
    let broker = thread::spawn(move || -> std::io::Result<()> {
        let mut stream = accept(&listener)?;
        stream.set_read_timeout(Some(Duration::from_secs(3)))?;
        let connect = read_packet(&mut stream)?;
        assert_eq!(connect[0] >> 4, 1);
        stream.write_all(&[0x20, 0x02, 0x00, 0x00])?;
        let publish = read_packet(&mut stream)?;
        assert_eq!(publish[0] >> 4, 3);
        Ok(())
    });

    let out = run_bounded(
        &[
            "--lang",
            "en",
            "pub",
            "-u",
            &uri,
            "--qos",
            "1",
            "--wait",
            "--ack-timeout",
            "1",
            "topic",
            "payload",
        ],
        Duration::from_secs(4),
    )?;
    broker
        .join()
        .map_err(|_| std::io::Error::other("broker thread panicked"))??;

    assert_eq!(out.status.code(), Some(3), "{}", text(&out.stderr));
    assert!(
        text(&out.stderr).contains("acknowledgment"),
        "{}",
        text(&out.stderr)
    );
    assert!(out.stdout.is_empty(), "{}", text(&out.stdout));
    Ok(())
}
