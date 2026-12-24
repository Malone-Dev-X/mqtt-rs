use super::{network::Broker, run, text};
use std::io::Read;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Publisher(Child);
impl Drop for Publisher {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn publication_wait_finishes_in_both_languages_for_all_qos() -> std::io::Result<()> {
    for lang in ["en", "zh-CN"] {
        let (_broker, uri) = Broker::start(lang, true)?;
        for qos in ["0", "1", "2"] {
            let topic = format!("i18n/wait/{lang}/{qos}");
            let payload = format!("--lang=zh-CN/{lang}/{qos}");
            let mut publisher = Publisher(
                Command::new(env!("CARGO_BIN_EXE_mqtt"))
                    .args([
                        "--lang", lang, "pub", "-u", &uri, "--qos", qos, "--wait", "--retain",
                        &topic, "--", &payload,
                    ])
                    .env("NO_COLOR", "1")
                    .env("TERM", "dumb")
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()?,
            );
            let deadline = Instant::now() + Duration::from_secs(5);
            let status = loop {
                if let Some(status) = publisher.0.try_wait()? {
                    break status;
                }
                assert!(
                    Instant::now() < deadline,
                    "pub --wait hung: lang={lang}, qos={qos}"
                );
                std::thread::sleep(Duration::from_millis(10));
            };
            let mut stdout = String::new();
            let mut stderr = String::new();
            if let Some(mut stream) = publisher.0.stdout.take() {
                stream.read_to_string(&mut stdout)?;
            }
            if let Some(mut stream) = publisher.0.stderr.take() {
                stream.read_to_string(&mut stderr)?;
            }
            assert!(status.success(), "{lang}, qos={qos}: {stderr}");
            assert!(stdout.is_empty(), "{stdout}");
            assert!(stderr.is_empty(), "{stderr}");
            let output = run(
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
                    &topic,
                ],
                &[],
            )?;
            assert!(output.status.success(), "{}", text(&output.stderr));
            assert_eq!(
                text(&output.stdout),
                format!("{topic} {payload} [qos:0 retain]\n"),
                "lang={lang}, qos={qos}"
            );
            assert!(output.stderr.is_empty(), "{}", text(&output.stderr));
        }
    }
    Ok(())
}
