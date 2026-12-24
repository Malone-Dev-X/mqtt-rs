use super::*;

#[test]
fn exit_code_mapping() {
    assert_eq!(
        CliError::Usage(String::new()).exit_code(),
        crate::exit::USAGE
    );
    assert_eq!(
        CliError::Connect(String::new()).exit_code(),
        crate::exit::CONNECT
    );
    assert_eq!(
        CliError::Uri(mqtt_transport::TransportError::MissingHost).exit_code(),
        crate::exit::CONNECT
    );
    assert_eq!(
        CliError::Rejected(mqtt_proto::ReasonCode::NotAuthorized).exit_code(),
        crate::exit::PROTOCOL
    );
    assert_eq!(
        CliError::Topic(mqtt_proto::error::ProtoError::InvalidUtf8).exit_code(),
        crate::exit::PROTOCOL
    );
    assert_eq!(
        CliError::Filter(mqtt_proto::error::ProtoError::InvalidUtf8).exit_code(),
        crate::exit::PROTOCOL
    );
    assert_eq!(
        CliError::General(String::new()).exit_code(),
        crate::exit::GENERAL
    );
}

#[test]
fn typed_client_connections_keep_the_connect_exit_code_and_cause() {
    use std::error::Error;

    let error = from_client(mqtt_client::ClientError::Connect(
        mqtt_client::ClientConnectError::Transport(mqtt_transport::TransportError::MissingHost),
    ));

    assert_eq!(error.exit_code(), crate::exit::CONNECT);
    assert!(matches!(
        error,
        CliError::Client(mqtt_client::ClientError::Connect(_))
    ));
    assert!(Error::source(&error).is_some());
}

#[test]
fn safe_report_preserves_internal_sources_and_redacts_miette_output()
-> Result<(), Box<dyn std::error::Error>> {
    use miette::Diagnostic;
    use std::error::Error;
    let raw_cause = format!(
        "connect mqtt://alice:{}@host failed; token={}",
        ["top", "secret"].concat(),
        ["a", "bc"].concat()
    );
    let error = CliError::Client(mqtt_client::ClientError::Io(std::io::Error::other(
        raw_cause.clone(),
    )));
    let original = error.source().ok_or("client cause missing")?;
    assert!(
        original
            .downcast_ref::<mqtt_client::ClientError>()
            .is_some()
    );
    assert_eq!(
        original.source().ok_or("I/O cause missing")?.to_string(),
        raw_cause
    );
    let report = error.diagnostic();
    assert_eq!(
        report.code().ok_or("diagnostic code missing")?.to_string(),
        "mqtt::cli"
    );
    assert!(std::error::Error::source(&report).is_some());
    let rendered = format!("{:?}", miette::Report::new(report));
    assert!(rendered.contains("host"));
    assert!(rendered.contains("REDACTED"));
    assert!(!rendered.contains(&raw_cause));
    assert!(!rendered.contains(&["top", "secret"].concat()));
    assert!(!rendered.contains(&format!("token={}", ["a", "bc"].concat())));
    assert_eq!(error.exit_code(), crate::exit::CONNECT);
    Ok(())
}

#[test]
fn auth_configuration_retains_private_sources_without_rendering_them()
-> Result<(), Box<dyn std::error::Error>> {
    use std::error::Error;
    let private = ["private", "_authentication_detail"].concat();
    let error = CliError::Broker(mqtt_broker::BrokerError::Protocol(
        mqtt_broker::BrokerProtocolError::AuthFileRead(std::io::Error::other(private.clone())),
    ));
    let source = error.source().ok_or("broker cause missing")?;
    assert!(
        source
            .source()
            .ok_or("profile cause missing")?
            .source()
            .is_some()
    );
    let report = format!("{:?}", miette::Report::new(error.diagnostic()));
    assert!(report.contains("auth-file"));
    assert!(!report.contains(&private));
    Ok(())
}

#[test]
fn miette_causes_redact_debug_keys_headers_and_query_values()
-> Result<(), Box<dyn std::error::Error>> {
    use std::error::Error;
    let first = ["alpha", "_value"].concat();
    let last = ["omega", "_value"].concat();
    for raw in [
        format!(r#"{{"password":"{first} {last}", "detail":"timeout"}}"#),
        format!("Authorization: Digest username=alice, response={first},{last}\ntimeout"),
        format!("wss://host/mqtt?token={first},{last}&mode=safe timeout"),
    ] {
        let raw = format!("{raw:?}");
        let error = CliError::Client(mqtt_client::ClientError::Io(std::io::Error::other(
            raw.clone(),
        )));
        let cause = error
            .source()
            .and_then(Error::source)
            .ok_or("I/O cause missing")?;
        assert_eq!(cause.to_string(), raw);
        let report = format!("{:?}", miette::Report::new(error.diagnostic()));
        assert!(!report.contains(&first), "{report}");
        assert!(!report.contains(&last), "{report}");
        assert!(report.contains("timeout"), "{report}");
        assert!(report.contains("REDACTED"), "{report}");
        assert_eq!(error.exit_code(), crate::exit::CONNECT);
    }
    Ok(())
}
