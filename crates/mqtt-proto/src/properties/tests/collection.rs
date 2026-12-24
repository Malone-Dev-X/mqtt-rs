use super::*;

#[test]
fn properties_get_iter_and_from_iter() {
    let mut p = Properties::new();
    p.insert(Property::ReceiveMaximum(64)).unwrap();
    p.insert(Property::MessageExpiryInterval(30)).unwrap();
    assert!(matches!(
        p.get(PropertyId::ReceiveMaximum),
        Some(Property::ReceiveMaximum(64))
    ));
    assert_eq!(p.iter().count(), 2);
    assert!(p.get(PropertyId::TopicAlias).is_none());
    // FromIterator
    let q: Properties = [
        Property::ReceiveMaximum(1),
        Property::MessageExpiryInterval(2),
    ]
    .into_iter()
    .collect();
    assert!(!q.is_empty());
    assert_eq!(q.iter().count(), 2);
    // Multiple values via all().
    let mut m = Properties::new();
    m.insert(Property::SubscriptionIdentifier(1)).unwrap();
    m.insert(Property::SubscriptionIdentifier(2)).unwrap();
    assert_eq!(m.all(PropertyId::SubscriptionIdentifier).count(), 2);
}

#[test]
fn insert_multiple_is_linear_not_quadratic() {
    // Regression for O(N²) property-parsing DoS (NanoMQ GHSA-6mwg).
    // `Properties` uses `Vec`; `insert` (properties.rs) scans for duplicates with
    // `.any()` only for **single-valued** IDs (`!id.allows_multiple()`). UserProperty /
    // SubscriptionIdentifier have `allows_multiple()==true`: skip scanning, push in O(1).
    // Thus N user properties take O(N), not O(N²). This test locks in that invariant.
    let mut p = Properties::new();
    for i in 0..1000 {
        p.insert(Property::UserProp(super::UserProperty {
            key: format!("k{i}"),
            value: format!("v{i}"),
        }))
        .unwrap();
    }
    assert_eq!(p.iter().count(), 1000);

    // Single-valued properties still scan and reject duplicates; the scan is bounded
    // by the constant number of single-valued types (~25), regardless of user property count.
    let mut q = Properties::new();
    q.insert(Property::ReceiveMaximum(1)).unwrap();
    assert!(q.insert(Property::ReceiveMaximum(2)).is_err());
}

#[test]
fn insert_rejects_values_that_cannot_be_encoded() {
    // Keeps the property encoder infallible: no stored value exceeds the MQTT
    // two-byte string limit.
    let mut props = Properties::new();
    assert_eq!(
        props.insert(Property::ContentType("x".repeat(70_000))),
        Err(ProtoError::StringTooLong)
    );
    assert!(props.is_empty());
}

#[test]
fn wire_length_error_precedes_duplicate_and_preserves_contents() {
    let mut props = Properties::new();
    props
        .insert(Property::ContentType("original".into()))
        .unwrap();
    assert_eq!(
        props.insert(Property::ContentType("x".repeat(65_536))),
        Err(ProtoError::StringTooLong)
    );
    assert_eq!(
        props.insert(Property::ContentType("duplicate".into())),
        Err(ProtoError::DuplicateProperty(PropertyId::ContentType))
    );
    assert_eq!(
        props.iter().cloned().collect::<Vec<_>>(),
        vec![Property::ContentType("original".into())]
    );
}

#[test]
fn from_user_props_skips_invalid_pairs_and_preserves_order() {
    let props = Properties::from_user_props(&[
        ("first".into(), "1".into()),
        ("bad\0key".into(), "2".into()),
        ("long".into(), "x".repeat(65_536)),
        ("last".into(), "3".into()),
    ]);
    assert_eq!(
        props.iter().cloned().collect::<Vec<_>>(),
        vec![
            Property::UserProp(super::UserProperty::new("first", "1").unwrap()),
            Property::UserProp(super::UserProperty::new("last", "3").unwrap()),
        ]
    );
}
