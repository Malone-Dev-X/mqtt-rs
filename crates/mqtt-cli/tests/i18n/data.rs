use super::{run, text};
use std::process::{Command, Stdio};

#[test]
fn completions_close_cleanly_when_the_reader_disappears() -> Result<(), Box<dyn std::error::Error>>
{
    for lang in ["en", "zh-CN"] {
        let mut child = Command::new(env!("CARGO_BIN_EXE_mqtt"))
            .args(["--lang", lang, "completions", "bash"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        drop(child.stdout.take());
        let output = child.wait_with_output()?;
        assert!(output.status.success(), "{}", text(&output.stderr));
        assert!(output.stderr.is_empty());
    }
    Ok(())
}

#[test]
fn profiles_acknowledge_in_selected_language_but_toml_is_invariant()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join(format!("mqtt-cli-i18n-{}", std::process::id()));
    std::fs::create_dir_all(&dir)?;
    let mut listings = Vec::new();
    for (lang, added, removed, default) in [
        ("en", "Added", "Removed", "Default"),
        ("zh-CN", "已添加", "已删除", "默认"),
    ] {
        let path = dir.join(format!("{lang}.toml"));
        let path = path.to_string_lossy();
        for (args, marker) in [
            (
                vec!["config", "add", "test", "--uri", "mqtt://127.0.0.1:1883"],
                added,
            ),
            (vec!["config", "use", "test"], default),
        ] {
            let output = run(&args, &[("MQTT_LANG", lang), ("MQTT_CLI_HOME", &path)])?;
            assert!(output.status.success(), "{}", text(&output.stderr));
            assert!(text(&output.stderr).contains(marker));
            assert!(output.stdout.is_empty());
        }
        let output = run(
            &["config", "list"],
            &[("MQTT_LANG", lang), ("MQTT_CLI_HOME", &path)],
        )?;
        assert!(output.status.success());
        assert!(output.stderr.is_empty());
        listings.push(output.stdout);
        let output = run(
            &["config", "remove", "test"],
            &[("MQTT_LANG", lang), ("MQTT_CLI_HOME", &path)],
        )?;
        assert!(output.status.success());
        assert!(text(&output.stderr).contains(removed));
    }
    assert_eq!(listings[0], listings[1]);
    assert!(text(&listings[0]).contains("[profiles.test]"));
    std::fs::remove_dir_all(dir)?;
    Ok(())
}
