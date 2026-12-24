use super::{run_bounded, text};
use std::time::Duration;

#[test]
fn unrepresentable_ack_deadline_is_rejected_before_publication() -> std::io::Result<()> {
    for (language, marker) in [
        ("en", "--ack-timeout is too large"),
        ("zh-CN", "--ack-timeout 过大"),
    ] {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let uri = format!("mqtt://{}", listener.local_addr()?);
        let out = run_bounded(
            &[
                "--lang",
                language,
                "pub",
                "-u",
                &uri,
                "topic",
                "payload",
                "--qos",
                "1",
                "--wait",
                "--ack-timeout",
                "18446744073709551615",
                "--connect-timeout",
                "1",
            ],
            Duration::from_secs(5),
        )?;
        assert_eq!(out.status.code(), Some(2), "{}", text(&out.stderr));
        assert!(
            matches!(listener.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
            "invalid ACK timeout opened a network connection"
        );
        assert!(text(&out.stderr).contains(marker), "{}", text(&out.stderr));
        assert!(out.stdout.is_empty());
    }
    Ok(())
}
