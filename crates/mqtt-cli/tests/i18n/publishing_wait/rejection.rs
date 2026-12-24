use super::{accept, read_packet, run_bounded, text};
use std::io::Write;
use std::net::TcpListener;
use std::thread;
use std::time::Duration;

#[test]
fn rejection_preserves_reason_and_broker_text_in_both_languages() -> std::io::Result<()> {
    for (lang, marker) in [
        ("en", "Broker rejected publication"),
        ("zh-CN", "消息代理拒绝了发布"),
    ] {
        for qos in ["1", "2"] {
            let listener = TcpListener::bind("127.0.0.1:0")?;
            let uri = format!("mqtt://{}", listener.local_addr()?);
            let broker_text = "policy 拒绝; id=7";
            let broker = thread::spawn(move || -> std::io::Result<()> {
                let mut stream = accept(&listener)?;
                assert_eq!(read_packet(&mut stream)?[0] >> 4, 1);
                stream.write_all(&[0x20, 0x03, 0x00, 0x00, 0x00])?;
                let publish = read_packet(&mut stream)?;
                assert_eq!(publish[0] >> 4, 3);
                assert!(publish[1] < 128);
                let topic_len = usize::from(u16::from_be_bytes([publish[2], publish[3]]));
                let id = &publish[4 + topic_len..6 + topic_len];
                let props_len = 3 + broker_text.len();
                let mut ack = vec![
                    if qos == "1" { 0x40 } else { 0x50 },
                    (4 + props_len) as u8,
                    id[0],
                    id[1],
                    0x87,
                    props_len as u8,
                    0x1f,
                    0x00,
                    broker_text.len() as u8,
                ];
                ack.extend_from_slice(broker_text.as_bytes());
                stream.write_all(&ack)?;
                Ok(())
            });
            let out = run_bounded(
                &[
                    "--lang",
                    lang,
                    "pub",
                    "-u",
                    &uri,
                    "--protocol-version",
                    "5.0",
                    "--qos",
                    qos,
                    "--wait",
                    "--ack-timeout",
                    "2",
                    "topic",
                    "payload",
                ],
                Duration::from_secs(4),
            )?;
            broker
                .join()
                .map_err(|_| std::io::Error::other("broker thread panicked"))??;
            let stderr = text(&out.stderr);
            assert_eq!(out.status.code(), Some(4), "{lang}, qos={qos}: {stderr}");
            for detail in [marker, "0x87", broker_text] {
                assert!(stderr.contains(detail), "{lang}, qos={qos}: {stderr}");
            }
            if lang == "zh-CN" {
                assert!(!stderr.contains("reason string:"), "{stderr}");
            }
            assert!(out.stdout.is_empty(), "{}", text(&out.stdout));
        }
    }
    Ok(())
}
