//! Language selection and presentation contracts exercised through the real binary.
use std::process::{Command, Output};

#[path = "i18n/data.rs"]
mod data;
#[path = "i18n/errors.rs"]
mod errors;
#[path = "i18n/network.rs"]
mod network;
#[path = "i18n/publishing.rs"]
mod publishing;
#[path = "i18n/publishing_wait.rs"]
mod publishing_wait;
#[path = "i18n/review.rs"]
mod review;

fn run(args: &[&str], env: &[(&str, &str)]) -> std::io::Result<Output> {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_mqtt"));
    cmd.args(args).env("NO_COLOR", "1").env("TERM", "dumb");
    cmd.env(
        "MQTT_CLI_HOME",
        std::env::temp_dir().join(format!("mqtt-i18n-empty-{}.toml", std::process::id())),
    );
    for name in ["MQTT_LANG", "LC_ALL", "LC_MESSAGES", "LANG", "LANGUAGE"] {
        cmd.env_remove(name);
    }
    cmd.env("LC_ALL", "C");
    cmd.envs(env.iter().copied());
    cmd.output()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[test]
fn every_help_uses_selected_language() -> std::io::Result<()> {
    for path in [
        "",
        "broker",
        "pub",
        "sub",
        "bench",
        "config",
        "config add",
        "config list",
        "config remove",
        "config use",
        "completions",
    ] {
        for (lang, heading) in [("en", "Usage:"), ("zh-CN", "用法：")] {
            let mut args = vec!["--lang", lang];
            args.extend(path.split_whitespace());
            args.push("--help");
            let out = run(&args, &[])?;
            assert!(out.status.success(), "{args:?}: {}", text(&out.stderr));
            let help = text(&out.stdout);
            assert!(help.contains(heading), "{args:?}: {help}");
            assert!(out.stderr.is_empty());
            assert!(
                !help.contains("cli-command-") && !help.contains("cli-arg-"),
                "unresolved message: {help}"
            );
            if lang == "en" {
                assert!(
                    !help.chars().any(|c| ('\u{4e00}'..='\u{9fff}').contains(&c)),
                    "{help}"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn help_order_and_locale_precedence() -> std::io::Result<()> {
    for args in [
        vec!["--help", "--lang=zh-CN"],
        vec!["pub", "--help", "--lang", "zh_Hans_CN"],
        vec!["--lang", "auto", "--help"],
    ] {
        let out = run(&args, &[("MQTT_LANG", "zh_CN.UTF-8")])?;
        assert!(out.status.success(), "{}", text(&out.stderr));
        assert!(text(&out.stdout).contains("用法："));
    }
    for (env, chinese) in [
        (vec![("MQTT_LANG", "en"), ("LC_ALL", "zh_CN.UTF-8")], false),
        (vec![("LC_ALL", "zh_CN.UTF-8"), ("LANG", "en")], true),
        (vec![("LC_ALL", ""), ("LC_MESSAGES", "zh-Hans")], true),
        (
            vec![
                ("LC_ALL", ""),
                ("LANG", "en_US.UTF-8"),
                ("LANGUAGE", "zh-CN:en"),
            ],
            true,
        ),
        (vec![("LC_ALL", "C"), ("LANGUAGE", "zh-CN")], false),
    ] {
        let out = run(&["--help"], &env)?;
        assert!(out.status.success());
        assert_eq!(text(&out.stdout).contains("用法："), chinese);
    }
    Ok(())
}

#[test]
fn parser_errors_are_localized_on_stderr() -> std::io::Result<()> {
    for args in [
        vec!["--bogus"],
        vec!["nonesuch"],
        vec!["pub"],
        vec!["pub", "topic", "payload", "--qos", "bad"],
        vec!["pub", "t", "p", "--file"],
        vec!["-q", "-v", "sub"],
        vec!["--lang", "zh-CN", "--lang", "en", "sub"],
        vec!["completions", "unknown"],
        vec!["config"],
        vec!["pub", "t", "p", "extra"],
    ] {
        for (lang, marker) in [("en", "error:"), ("zh-CN", "错误：")] {
            let mut all = vec!["--lang", lang];
            all.extend(args.iter().copied());
            let out = run(&all, &[])?;
            assert_eq!(out.status.code(), Some(2), "{all:?}");
            assert!(out.stdout.is_empty(), "{all:?}");
            assert!(
                text(&out.stderr).contains(marker),
                "{all:?}: {}",
                text(&out.stderr)
            );
        }
    }
    Ok(())
}

#[test]
fn invalid_explicit_language_is_a_usage_error() -> std::io::Result<()> {
    for (args, env) in [
        (vec!["--lang", "zh-TW", "--help"], vec![]),
        (vec!["--help"], vec![("MQTT_LANG", "fr")]),
        (vec!["--lang=", "sub"], vec![]),
    ] {
        let out = run(&args, &env)?;
        assert_eq!(out.status.code(), Some(2));
        assert!(out.stdout.is_empty());
        assert!(text(&out.stderr).contains("zh-CN"));
    }
    Ok(())
}

#[test]
fn option_values_and_terminated_payload_do_not_select_language() -> std::io::Result<()> {
    for args in [
        vec!["pub", "t", "--", "--lang=zh-CN"],
        vec!["pub", "t", "--file=--lang=zh-CN"],
        vec!["pub", "t", "--client-id=--lang=zh-CN", "p"],
    ] {
        let mut all = vec!["--lang", "en", "-u", "mqtt://127.0.0.1:1"];
        all.extend(args);
        all.extend(["--connect-timeout", "0"]);
        let out = run(&all, &[])?;
        assert!(!out.status.success());
        assert!(!text(&out.stderr).contains("错误"), "{}", text(&out.stderr));
        assert!(!text(&out.stderr).contains("unsupported language"));
    }
    Ok(())
}

#[test]
fn completion_descriptions_localize_but_tokens_do_not() -> std::io::Result<()> {
    for shell in ["bash", "zsh", "fish", "powershell"] {
        for lang in ["en", "zh-CN"] {
            let out = run(&["--lang", lang, "completions", shell], &[])?;
            assert!(out.status.success(), "{}", text(&out.stderr));
            let script = text(&out.stdout);
            assert!(
                script.contains("--lang") || script.contains("-l lang"),
                "{shell}"
            );
            assert!(
                script.contains("--uri") || script.contains("-l uri"),
                "{shell}"
            );
            assert!(script.contains("broker"));
            assert!(out.stderr.is_empty());
            if shell == "fish" && lang == "zh-CN" {
                assert!(script.contains("语言"));
            }
        }
    }
    Ok(())
}
