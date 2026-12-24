use crate::sanitize_diagnostic;

#[test]
fn debug_escaped_keys_and_quoted_values_redact_the_entire_credential() {
    let first = ["alpha", "_value"].concat();
    let last = ["omega", "_value"].concat();
    for raw in [
        format!(r#"{{"password":"{first} {last}", "detail":"timeout"}}"#),
        format!("password=\"{first} {last}\"; detail=timeout"),
        format!(r#"{{"api_key":"{first} \" {last}", "detail":"timeout"}}"#),
    ] {
        let mut input = raw;
        for _ in 0..3 {
            let sanitized = sanitize_diagnostic(&input);
            assert!(!sanitized.contains(&first), "{sanitized}");
            assert!(!sanitized.contains(&last), "{sanitized}");
            assert!(sanitized.contains("timeout"), "{sanitized}");
            assert!(sanitized.contains("REDACTED"), "{sanitized}");
            assert_eq!(sanitize_diagnostic(&sanitized), sanitized);
            input = format!("{input:?}");
        }
    }
}

#[test]
fn authorization_parameters_are_redacted_through_the_header_boundary() {
    let credential = ["alpha", "_omega"].concat();
    for value in [
        format!("Digest username=alice, response={credential}"),
        format!("Digest username=\"alice\"; response=\"{credential}\""),
    ] {
        for key in ["Authorization", "Proxy-Authorization"] {
            let input = format!("{key}: {value}\nconnection refused");
            assert_eq!(
                sanitize_diagnostic(&input),
                format!("{key}: [REDACTED]\nconnection refused")
            );
            let quoted = format!(r#"{{"{key}": {value:?}, "detail":"timeout"}}"#);
            let sanitized = sanitize_diagnostic(&quoted);
            assert!(!sanitized.contains(&credential), "{sanitized}");
            assert!(sanitized.contains("timeout"), "{sanitized}");
            assert_eq!(sanitize_diagnostic(&sanitized), sanitized);
        }
    }
}

#[test]
fn authorization_in_debug_strings_keeps_the_enclosing_container_and_next_line() {
    let credential = ["alpha", "_omega"].concat();
    let input = format!("Authorization: Digest username=alice, response={credential}\ncontext");
    assert_eq!(
        sanitize_diagnostic(&format!("{input:?}")),
        r#""Authorization: [REDACTED]\ncontext""#
    );
    let input =
        format!(r#"{{error: "Authorization: Digest response={credential}", detail: "timeout"}}"#);
    assert_eq!(
        sanitize_diagnostic(&input),
        r#"{error: "Authorization: [REDACTED]", detail: "timeout"}"#
    );
}

#[test]
fn uri_query_credentials_use_parameter_boundaries_instead_of_prose_punctuation() {
    for credential in [
        ["alpha", ",omega"].concat(),
        ["alpha", ";omega)}]?:=/tail"].concat(),
        ["alpha", "%20omega"].concat(),
    ] {
        let input = format!("connect wss://host/mqtt?token={credential}&mode=safe#fragment failed");
        let expected = "connect wss://host/mqtt?token=[REDACTED]&mode=safe#fragment failed";
        assert_eq!(sanitize_diagnostic(&input), expected);
        assert_eq!(sanitize_diagnostic(expected), expected);
    }
    let input = format!(
        "mqtt://user:{}@host?password={}&api_key={}&mode=safe",
        ["alpha", ",omega"].concat(),
        ["alpha", ";omega"].concat(),
        ["alpha", ")omega"].concat()
    );
    assert_eq!(
        sanitize_diagnostic(&input),
        "mqtt://[REDACTED]@host?password=[REDACTED]&api_key=[REDACTED]&mode=safe"
    );
}
