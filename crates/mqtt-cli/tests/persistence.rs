#![cfg(feature = "redb-store")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{
    Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[path = "persistence/offline.rs"]
mod offline;
#[path = "persistence/will.rs"]
mod will;

static NEXT_FIXTURE: AtomicU64 = AtomicU64::new(0);

struct Fixture {
    config: PathBuf,
    database: PathBuf,
}

impl Fixture {
    fn start(&self, resumed: bool) -> (Broker, TcpStream) {
        let (broker, socket) = start_ready(&self.config);
        (broker, peer(&socket, false, resumed))
    }

    fn new() -> Self {
        let ordinal = NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed);
        let suffix = format!(
            "{}-{}-{}",
            std::process::id(),
            ordinal,
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let config = std::env::temp_dir().join(format!("mqtt-cli-{suffix}.toml"));
        let database = std::env::temp_dir().join(format!("mqtt-cli-{suffix}.redb"));
        let path = database.to_string_lossy().replace('\\', "/");
        std::fs::write(&config, format!("store_backend = {{ redb = {path:?} }}")).unwrap();
        Self { config, database }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.config);
        let _ = std::fs::remove_file(&self.database);
    }
}

struct Broker(Child);

impl Broker {
    fn start(config: &std::path::Path, address: &str) -> Self {
        Self(
            Command::new(env!("CARGO_BIN_EXE_mqtt"))
                .args(["broker", "--quiet", "--listen", address, "--config"])
                .arg(config)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        )
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Serialize port allocation through the broker bind so parallel tests cannot steal the
/// probed ephemeral port before the child process binds it.
static START_LOCK: Mutex<()> = Mutex::new(());

fn start_ready(config: &std::path::Path) -> (Broker, String) {
    let _guard = START_LOCK
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    // Outbound test connections can briefly claim the probed local port before the
    // child binds it; retry with a fresh port when the child exits early.
    for _ in 0..5 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let socket = listener.local_addr().unwrap().to_string();
        drop(listener);
        let mut broker = Broker::start(config, &format!("mqtt://{socket}"));
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if broker.0.try_wait().unwrap().is_some() {
                break;
            }
            if TcpStream::connect(&socket).is_ok() {
                if broker.0.try_wait().unwrap().is_none() {
                    return (broker, socket);
                }
                break;
            }
            if Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    panic!("CLI broker did not start after retrying port allocation");
}

fn peer(address: &str, clean: bool, resumed: bool) -> TcpStream {
    connect(address, b"cli", clean, resumed)
}

fn connect(address: &str, id: &[u8; 3], clean: bool, resumed: bool) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut stream = loop {
        if let Ok(stream) = TcpStream::connect(address) {
            break stream;
        }
        assert!(Instant::now() < deadline, "CLI broker did not start");
        std::thread::sleep(Duration::from_millis(10));
    };
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut connect = *b"\x10\x0f\0\x04MQTT\x04\x02\0\0\0\x03cli";
    connect[9] = u8::from(clean) << 1;
    connect[14..].copy_from_slice(id);
    stream.write_all(&connect).unwrap();
    assert_eq!(packet(&mut stream), (0x20, vec![u8::from(resumed), 0]));
    stream
}

fn packet(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut header = [0; 2];
    stream.read_exact(&mut header).unwrap();
    assert!(header[1] < 128, "fixture uses short frames");
    let mut body = vec![0; header[1] as usize];
    stream.read_exact(&mut body).unwrap();
    (header[0], body)
}

#[test]
fn cli_redb_retained_survives_process_termination_and_restart() {
    let fixture = Fixture::new();
    let (first, socket) = start_ready(&fixture.config);
    let mut stream = peer(&socket, true, false);
    stream.write_all(b"\x33\x0e\0\x04disk\0\x01stored").unwrap();
    assert_eq!(packet(&mut stream), (0x40, vec![0, 1]));
    drop(stream);
    drop(first);
    let (_second, socket) = start_ready(&fixture.config);
    let mut stream = peer(&socket, true, false);
    stream.write_all(b"\x82\x09\0\x02\0\x04disk\x01").unwrap();
    let first = packet(&mut stream);
    let second = packet(&mut stream);
    let ((ack, reasons), (header, body)) = if first.0 == 0x90 {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!((ack, reasons), (0x90, vec![0, 2, 1]));
    assert_eq!(header & 0xf0, 0x30);
    assert!(body.ends_with(b"stored"));
    assert!(fixture.database.is_file());
}

#[test]
fn cli_redb_resumes_both_qos2_directions_after_process_kills() {
    let fixture = Fixture::new();
    let (first, mut stream) = fixture.start(false);
    stream.write_all(b"\x82\x09\0\x02\0\x04disk\x02").unwrap();
    assert_eq!(packet(&mut stream), (0x90, vec![0, 2, 2]));
    stream.write_all(b"\x34\x0e\0\x04disk\0\x2astored").unwrap();
    assert_eq!(packet(&mut stream), (0x50, vec![0, 42]));
    // Kill with the socket open so a disconnect snapshot cannot save the exchange.
    drop(first);

    let (second, mut stream) = fixture.start(true);
    stream.write_all(b"\x62\x02\0\x2a").unwrap();
    let a = packet(&mut stream);
    let b = packet(&mut stream);
    let (complete, publish) = if a.0 == 0x70 { (a, b) } else { (b, a) };
    assert_eq!(complete, (0x70, vec![0, 42]));
    assert_eq!(publish.0, 0x34);
    assert_eq!(&publish.1[..6], b"\0\x04disk");
    assert_eq!(&publish.1[8..], b"stored");
    let id = publish.1[6..8].to_vec();
    stream.write_all(&[0x50, 2, id[0], id[1]]).unwrap();
    assert_eq!(packet(&mut stream), (0x62, id.clone()));
    drop(second);

    let (third, mut stream) = fixture.start(true);
    assert_eq!(packet(&mut stream), (0x62, id.clone()));
    // PINGRESP is a processing barrier after PUBCOMP.
    stream.write_all(&[0x70, 2, id[0], id[1], 0xc0, 0]).unwrap();
    assert_eq!(packet(&mut stream), (0xd0, vec![]));
    drop(third);

    let (_fourth, mut stream) = fixture.start(true);
    // A duplicate inbound PUBREL must be acknowledged without delivering again.
    stream.write_all(b"\x62\x02\0\x2a\xc0\0").unwrap();
    assert_eq!(packet(&mut stream), (0x70, vec![0, 42]));
    assert_eq!(packet(&mut stream), (0xd0, vec![]));
}
