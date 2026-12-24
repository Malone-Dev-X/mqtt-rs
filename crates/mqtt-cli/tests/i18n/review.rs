use super::{run, text};

#[test]
fn deeper_global_language_overrides_parent_for_help_and_runtime() -> std::io::Result<()> {
    for (outer, inner, usage, error) in [
        ("en", "zh-CN", "用法：", "连接超时"),
        ("zh-CN", "en", "Usage:", "Connection timed out"),
    ] {
        let out = run(&["--lang", outer, "sub", "--lang", inner, "--help"], &[])?;
        assert!(out.status.success());
        assert!(text(&out.stdout).contains(usage), "{}", text(&out.stdout));
        let out = run(
            &[
                "--lang",
                outer,
                "sub",
                "--lang",
                inner,
                "--connect-timeout",
                "0",
                "-u",
                "mqtt://127.0.0.1:1",
                "t",
            ],
            &[],
        )?;
        assert_eq!(out.status.code(), Some(3));
        assert!(text(&out.stderr).contains(error), "{}", text(&out.stderr));
        let out = run(
            &["--lang", outer, "config", "--lang", inner, "list", "--help"],
            &[],
        )?;
        assert!(out.status.success());
        assert!(text(&out.stdout).contains(usage), "{}", text(&out.stdout));
    }
    Ok(())
}

#[test]
fn verbose_connection_logs_preserve_the_underlying_failure() -> std::io::Result<()> {
    for (language, explanation) in [
        ("en", "Connection attempt failed"),
        ("zh-CN", "连接尝试失败"),
    ] {
        let out = run(
            &[
                "--lang",
                language,
                "-v",
                "sub",
                "-u",
                "unknown://127.0.0.1:1",
                "t",
                "--connect-timeout",
                "1",
            ],
            &[],
        )?;
        let stderr = text(&out.stderr);
        assert!(stderr.contains(explanation), "{stderr}");
        assert!(stderr.contains("unsupported scheme: unknown"), "{stderr}");
        assert!(out.stdout.is_empty());
    }
    Ok(())
}
