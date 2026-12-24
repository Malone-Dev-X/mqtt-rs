use super::Localized;
use std::sync::Arc;

#[test]
fn unclassified_upstream_event_keeps_its_message_and_error()
-> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::temp_dir().join(format!("mqtt-tracing-{}.txt", std::process::id()));
    let file = Arc::new(std::fs::File::create(&path)?);
    let subscriber = tracing_subscriber::fmt()
        .event_format(Localized)
        .with_writer(file)
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        tracing::error!(error = "opaque failure", "upstream explanation");
    });
    let output = std::fs::read_to_string(&path)?;
    std::fs::remove_file(path)?;
    assert!(output.contains("upstream explanation"), "{output}");
    assert!(output.contains("opaque failure"), "{output}");
    Ok(())
}

#[test]
fn log_fields_and_fallback_messages_redact_sensitive_values()
-> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::temp_dir().join(format!("mqtt-tracing-safe-{}.txt", std::process::id()));
    let subscriber = tracing_subscriber::fmt()
        .event_format(Localized)
        .with_writer(Arc::new(std::fs::File::create(&path)?))
        .finish();
    let value = ["sample", "_credential"].concat();
    tracing::subscriber::with_default(subscriber, || {
        tracing::error!(password = %format!("{value} with spaces"), error = %format!("mqtt://u:{value}@host"), "token={value}; connection failed");
    });
    let output = std::fs::read_to_string(&path)?;
    std::fs::remove_file(path)?;
    assert!(output.contains("REDACTED"));
    assert!(!output.contains(&value));
    assert!(output.contains("connection failed"));
    Ok(())
}

#[test]
fn debug_fields_and_messages_redact_escaped_keys_headers_and_query_values()
-> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::temp_dir().join(format!(
        "mqtt-tracing-boundaries-{}.txt",
        std::process::id()
    ));
    let subscriber = tracing_subscriber::fmt()
        .event_format(Localized)
        .with_writer(Arc::new(std::fs::File::create(&path)?))
        .finish();
    let first = ["alpha", "_value"].concat();
    let last = ["omega", "_value"].concat();
    tracing::subscriber::with_default(subscriber, || {
        for value in [
            format!(r#"{{"password":"{first} {last}"}}"#),
            format!("password=\"{first} {last}\""),
            format!("Authorization: Digest username=alice, response={first},{last}"),
            format!("wss://host/mqtt?token={first},{last}&mode=safe"),
        ] {
            tracing::error!(error = %value, detail = ?value, context = "timeout", "{value}");
        }
    });
    let output = std::fs::read_to_string(&path)?;
    std::fs::remove_file(path)?;
    assert!(!output.contains(&first), "{output}");
    assert!(!output.contains(&last), "{output}");
    assert_eq!(output.lines().count(), 4);
    assert!(
        output
            .lines()
            .all(|line| line.contains("timeout") && line.contains("REDACTED"))
    );
    Ok(())
}
