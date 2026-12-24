use super::*;
use mqtt_proto::Property;

#[test]
fn properties_preserve_empty_keys_equals_and_duplicate_order() -> Result<(), CliError> {
    let props = build_properties(&["=empty-key".into(), "a=b=c".into(), "a=last".into()])?;
    let got: Vec<_> = props
        .iter()
        .filter_map(|p| match p {
            Property::UserProp(value) => Some((value.key.as_str(), value.value.as_str())),
            _ => None,
        })
        .collect();
    assert_eq!(got, [("", "empty-key"), ("a", "b=c"), ("a", "last")]);
    Ok(())
}

#[test]
fn properties_report_the_first_invalid_entry() -> Result<(), String> {
    let first = build_properties(&["missing-separator".into()])
        .err()
        .ok_or("invalid property succeeded")?;
    let combined = build_properties(&["missing-separator".into(), "bad\0=value".into()])
        .err()
        .ok_or("first invalid property succeeded")?;
    assert_eq!(first.to_string(), combined.to_string());
    assert_eq!(first.exit_code(), combined.exit_code());
    assert!(matches!(
        build_properties(&["bad\0=value".into(), "missing-separator".into()]),
        Err(CliError::Property(_))
    ));
    Ok(())
}

#[test]
fn one_shot_submission_requires_a_send_before_exit() {
    assert!(require_sent(PublishResult::Sent).is_ok());
    assert!(
        matches!(require_sent(PublishResult::QueuedOffline), Err(error) if error.exit_code() == crate::exit::CONNECT)
    );
}
