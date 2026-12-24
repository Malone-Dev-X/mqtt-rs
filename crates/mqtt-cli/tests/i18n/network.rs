use super::{run, text};
use std::io::Read;
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

pub(super) struct Broker(Child);
impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
impl Broker {
    pub(super) fn start(lang: &str, quiet: bool) -> std::io::Result<(Self, String)> {
        let port = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
        let uri = format!("mqtt://127.0.0.1:{port}");
        let mut command = Command::new(env!("CARGO_BIN_EXE_mqtt"));
        command.args(["--lang", lang, "broker", "--listen", &uri]);
        if quiet {
            command.arg("--quiet");
        }
        let child = command
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        let guard = Self(child);
        let mut ready = false;
        for _ in 0..100 {
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                ready = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(ready, "broker did not start");
        Ok((guard, uri))
    }
    fn logs(&mut self) -> std::io::Result<String> {
        self.0.kill()?;
        self.0.wait()?;
        let mut logs = String::new();
        if let Some(mut stream) = self.0.stderr.take() {
            stream.read_to_string(&mut logs)?;
        }
        Ok(logs)
    }
}

#[test]
fn localized_brokers_preserve_payloads_and_benchmark_protocol() -> std::io::Result<()> {
    for (lang, listening, connected) in [
        ("en", "Listening on", "Client connected."),
        ("zh-CN", "正在监听", "客户端已连接。"),
    ] {
        let (mut broker, uri) = Broker::start(lang, false)?;
        let out = run(
            &[
                "--lang",
                lang,
                "pub",
                "-u",
                &uri,
                "--retain",
                "i18n/topic",
                "--",
                "--lang=zh-CN",
            ],
            &[],
        )?;
        assert!(out.status.success(), "{}", text(&out.stderr));
        assert!(out.stdout.is_empty());
        let out = run(
            &[
                "--lang",
                lang,
                "sub",
                "-u",
                &uri,
                "--count",
                "1",
                "--timeout",
                "3",
                "i18n/+",
            ],
            &[],
        )?;
        assert!(out.status.success(), "{}", text(&out.stderr));
        let line = text(&out.stdout);
        assert!(
            matches!(
                line.trim(),
                "i18n/topic --lang=zh-CN [qos:0]" | "i18n/topic --lang=zh-CN [qos:0 retain]"
            ),
            "{line}"
        );
        assert!(out.stderr.is_empty());
        let out = run(
            &[
                "--lang",
                lang,
                "bench",
                "-u",
                &uri,
                "--duration",
                "0",
                "--subscribers",
                "2",
            ],
            &[],
        )?;
        assert!(out.status.success(), "{}", text(&out.stderr));
        let report = text(&out.stdout);
        for label in ["published:", "delivered:", "dropped:"] {
            assert!(
                report
                    .lines()
                    .any(|l| l.starts_with(label) && l.split_whitespace().nth(1) == Some("0")),
                "{report}"
            );
        }
        assert!(report.contains("subscribers:   2 (actual: 2)"), "{report}");
        let stderr = text(&out.stderr);
        assert!(stderr.is_empty(), "{stderr}");
        assert!(!stderr.contains('\u{1b}') && !stderr.contains('\r'));
        let out = run(
            &[
                "--lang",
                lang,
                "bench",
                "-u",
                &uri,
                "--duration",
                "0",
                "--processes",
                "2",
            ],
            &[],
        )?;
        assert!(out.status.success(), "{}", text(&out.stderr));
        let report = text(&out.stdout);
        assert!(
            report.contains("published_total: 0") && report.contains("delivered_total: 0"),
            "{report}"
        );
        let logs = broker.logs()?;
        assert!(
            logs.contains(listening) && logs.contains(connected),
            "{logs}"
        );
        assert!(!logs.contains("cli-log-"));
    }
    Ok(())
}

#[test]
fn quiet_broker_has_no_banner_warning_or_human_logs() -> std::io::Result<()> {
    for lang in ["en", "zh-CN"] {
        let (mut broker, uri) = Broker::start(lang, true)?;
        let out = run(&["--lang", lang, "pub", "-u", &uri, "t", "p"], &[])?;
        assert!(out.status.success());
        assert!(broker.logs()?.is_empty());
    }
    Ok(())
}
