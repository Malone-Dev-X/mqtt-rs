use super::{run, text};

#[test]
fn runtime_categories_and_stdout_are_stable() -> std::io::Result<()> {
    for (args, code, en, zh) in [
        (vec!["sub"], 2, "no filters", "过滤器"),
        (vec!["pub", "t"], 2, "payload", "载荷"),
        (
            vec!["pub", "t", "p", "--ack-timeout", "1"],
            2,
            "--wait",
            "--wait",
        ),
        (
            vec!["pub", "t", "p", "--wait", "--ack-timeout", "0"],
            2,
            "Invalid value",
            "无效",
        ),
        (
            vec![
                "pub",
                "t",
                "p",
                "--qos",
                "0",
                "--wait",
                "--ack-timeout",
                "1",
                "-u",
                "mqtt://127.0.0.1:1",
                "--connect-timeout",
                "0",
            ],
            2,
            "requires QoS",
            "仅适用于 QoS",
        ),
        (
            vec!["pub", "t", "p", "--protocol-version", "4.0"],
            2,
            "--protocol-version",
            "--protocol-version",
        ),
        (vec!["pub", "t", "p", "--qos", "3"], 2, "QoS", "QoS"),
        (
            vec!["pub", "t", "p", "--format", "bogus"],
            2,
            "format",
            "格式",
        ),
        (vec!["pub", "bad/+", "p"], 4, "topic", "主题"),
        (
            vec!["pub", "t", "zz", "--format", "hex"],
            1,
            "hex",
            "十六进制",
        ),
        (
            vec!["pub", "t", "a", "--format", "hex"],
            1,
            "hex",
            "十六进制",
        ),
        (
            vec!["pub", "t", "你", "--format", "hex"],
            1,
            "hex",
            "十六进制",
        ),
        (vec!["config", "remove", "absent"], 2, "profile", "档案"),
        (vec!["pub", "t", "p", "--prop", "bad"], 2, "K=V", "K=V"),
        (
            vec!["pub", "t", "?", "--format", "base64"],
            1,
            "base64",
            "base64",
        ),
        (
            vec![
                "pub",
                "-u",
                "mqtt://127.0.0.1:1",
                "t",
                "p",
                "--connect-timeout",
                "0",
            ],
            3,
            "connect failed",
            "连接失败",
        ),
        (
            vec!["broker", "--config", "mqtt-i18n-nonexistent.toml"],
            1,
            "",
            "",
        ),
        (
            vec!["broker", "--listen", "mqtts://127.0.0.1:0"],
            2,
            "--tls-cert",
            "--tls-cert",
        ),
    ] {
        for (lang, marker) in [("en", en), ("zh-CN", zh)] {
            let mut all = vec!["--lang", lang];
            all.extend(args.iter().copied());
            let out = run(&all, &[])?;
            assert_eq!(
                out.status.code(),
                Some(code),
                "{all:?}: {}",
                text(&out.stderr)
            );
            assert!(out.stdout.is_empty());
            assert!(text(&out.stderr).contains(marker), "{}", text(&out.stderr));
        }
    }
    Ok(())
}

#[test]
fn topic_and_filter_depth_errors_keep_distinct_localized_details() -> std::io::Result<()> {
    let topic = vec!["level"; 65].join("/");
    for lang in ["en", "zh-CN"] {
        let (_broker, uri) = super::network::Broker::start(lang, true)?;
        for (command, en, zh) in [
            ("pub", "Topic layer limit exceeded", "主题层数超过上限"),
            (
                "sub",
                "Topic filter layer limit exceeded",
                "主题过滤器层数超过上限",
            ),
        ] {
            let mut args = vec!["--lang", lang, "--uri", &uri, command, &topic];
            if command == "pub" {
                args.push("payload");
            }
            let out = run(&args, &[])?;
            assert_eq!(out.status.code(), Some(4), "{}", text(&out.stderr));
            let marker = if lang == "en" { en } else { zh };
            assert!(text(&out.stderr).contains(marker), "{}", text(&out.stderr));
            assert!(out.stdout.is_empty());
        }
    }
    Ok(())
}
