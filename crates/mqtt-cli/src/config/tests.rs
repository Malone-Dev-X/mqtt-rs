use super::*;

#[test]
fn profile_lookup_resolves_named_profiles_only() {
    let mut cfg = ConfigFile::default();
    cfg.add(ProfileSpec {
        name: "dev".into(),
        uri: "mqtt://example:1883".into(),
        ca: None,
        cert: None,
        key: None,
        username: None,
    });

    assert_eq!(
        cfg.profile("dev").ok().map(|p| p.uri.as_str()),
        Some("mqtt://example:1883")
    );
    assert!(cfg.profile("missing").is_err());
}

#[test]
fn unknown_profile_fields_are_rejected() {
    assert!(toml::from_str::<ConfigFile>("unexpected = true").is_err());
    let profile = r#"
[profiles.dev]
name = "dev"
uri = "mqtt://127.0.0.1:1883"
unexpected = "typo"
"#;
    assert!(toml::from_str::<ConfigFile>(profile).is_err());
    let valid = r#"
default = "dev"

[profiles.dev]
name = "dev"
uri = "mqtt://127.0.0.1:1883"
username = "alice"
"#;
    let parsed = toml::from_str::<ConfigFile>(valid);
    assert!(parsed.is_ok());
    let Some(cfg) = parsed.ok() else {
        return;
    };
    assert_eq!(
        cfg.profile("dev").ok().map(|p| p.uri.as_str()),
        Some("mqtt://127.0.0.1:1883")
    );
}

#[test]
fn config_toml_roundtrip() {
    let dir = std::env::temp_dir().join(format!("mqtt_cli_cfg_{}", std::process::id()));
    std::fs::create_dir_all(&dir).ok();
    let path = dir.join("cli.toml");

    let mut cfg = ConfigFile::default();
    cfg.add(ProfileSpec {
        name: "dev".into(),
        uri: "mqtt://127.0.0.1:1883".into(),
        ca: None,
        cert: None,
        key: None,
        username: Some("alice".into()),
    });
    cfg.save(&path).ok();

    let loaded = ConfigFile::load(&path).ok();
    assert!(loaded.is_some());
    if let Some(l) = loaded {
        assert!(l.profiles.contains_key("dev"));
        let p = &l.profiles["dev"];
        assert_eq!(p.uri, "mqtt://127.0.0.1:1883");
        assert_eq!(p.username.as_deref(), Some("alice"));
    }

    // Remove the profile before cleaning up the temporary directory.
    let mut cfg2 = ConfigFile::load(&path).ok();
    if let Some(c) = cfg2.as_mut() {
        let _ = c.profiles.remove("dev");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
