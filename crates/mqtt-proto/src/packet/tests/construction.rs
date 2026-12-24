use super::*;

#[test]
fn packet_builders_full_coverage() {
    let t = TopicName::new("a/b").unwrap();
    let props = Properties::new();

    // LastWill builder chain (new / retain / props).
    let will = LastWill::new(t.clone(), bytes::Bytes::from_static(b"w"), QoS::AtLeastOnce)
        .retain(true)
        .props(props.clone());
    assert!(will.retain);

    // Connect builder chain (new / clean_start / keep_alive / credentials / will / props).
    let c = Connect::new(crate::ProtocolVersion::V5, "cli-1")
        .clean_start(false)
        .keep_alive(90)
        .credentials("user", bytes::Bytes::from_static(b"pass"))
        .will(will)
        .props(props.clone());
    assert!(!c.clean_start);
    assert_eq!(c.keep_alive, 90);
    assert!(c.username.is_some() && c.password.is_some());

    // Publish builder chain (new / packet_id / dup / retain / props).
    let p = Publish::new(t.clone(), bytes::Bytes::from_static(b"p"), QoS::ExactlyOnce)
        .packet_id(Some(pid(7)))
        .dup(true)
        .retain(true)
        .props(props.clone());
    assert!(p.dup && p.retain);
    assert!(p.packet_id.is_some());

    // SubscribeOptions builder chain (new / no_local / retain_as_published / retain_handling / subscription_id).
    let o = SubscribeOptions::new(QoS::AtLeastOnce)
        .no_local()
        .retain_as_published()
        .retain_handling(2)
        .subscription_id(42);
    assert!(o.no_local && o.retain_as_published);
    assert_eq!(o.retain_handling, 2);
    assert_eq!(o.subscription_id, Some(42));

    // Build SubRequest (SSOT: subscription_id belongs to options).
    let _req = SubRequest {
        filter: TopicFilter::new("a/+").unwrap(),
        options: o,
    };

    // Message builder chain (new / retain / properties).
    let m = Message::new(t.clone(), bytes::Bytes::from_static(b"m"), QoS::AtMostOnce)
        .retain(true)
        .properties(props.clone());
    assert!(m.retain);
}
