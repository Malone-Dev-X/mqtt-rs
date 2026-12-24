use super::{accept, read_packet, run_bounded, text};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;
use std::time::Duration;

#[test]
fn qos2_without_wait_keeps_connection_until_pubcomp() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    let uri = format!("mqtt://{}", listener.local_addr()?);
    let broker = thread::spawn(move || -> std::io::Result<()> {
        let mut stream = accept(&listener)?;
        assert_eq!(read_packet(&mut stream)?[0], 0x10);
        stream.write_all(&[0x20, 2, 0, 0])?;
        let publish = read_packet(&mut stream)?;
        assert_eq!(&publish[..5], &[0x35, 6, 0, 1, b't']);
        let (hi, lo) = (publish[5], publish[6]);
        stream.write_all(&[0x50, 2, hi, lo])?;
        assert_eq!(read_packet(&mut stream)?, [0x62, 2, hi, lo]);
        // A premature close would return EOF while the final ACK is withheld.
        stream.set_read_timeout(Some(Duration::from_millis(150)))?;
        assert!(matches!(stream.read(&mut [0]), Err(e) if matches!(e.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut)));
        stream.write_all(&[0x70, 2, hi, lo])
    });
    let out = run_bounded(
        &["pub", "-u", &uri, "--qos", "2", "--retain", "t", "x"],
        Duration::from_secs(5),
    )?;
    broker
        .join()
        .map_err(|_| std::io::Error::other("broker thread panicked"))??;
    assert!(out.status.success(), "{}", text(&out.stderr));
    Ok(())
}

#[test]
fn reconnect_keeps_the_original_ack_deadline() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let uri = format!("mqtt://{}", listener.local_addr()?);
    let broker = thread::spawn(move || -> std::io::Result<()> {
        let mut stream = accept(&listener)?;
        assert_eq!(read_packet(&mut stream)?[0] >> 4, 1);
        stream.write_all(&[0x20, 0x02, 0x00, 0x00])?;
        assert_eq!(read_packet(&mut stream)?[0] >> 4, 3);
        drop(stream);

        let mut stream = accept(&listener)?;
        assert_eq!(read_packet(&mut stream)?[0] >> 4, 1);
        // Complete the reconnect near the original three-second ACK deadline.
        thread::sleep(Duration::from_millis(1800));
        stream.write_all(&[0x20, 0x02, 0x00, 0x00])?;
        let mut remaining = Vec::new();
        stream.read_to_end(&mut remaining)?;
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
            "3",
            "topic",
            "payload",
        ],
        Duration::from_millis(4500),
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
