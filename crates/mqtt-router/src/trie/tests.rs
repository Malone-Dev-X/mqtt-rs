use super::*;

#[test]
fn nonexistent_unsubscribes_do_not_allocate_branches() -> Result<(), mqtt_proto::ProtoError> {
    let mut trie = Trie::new();
    let mut vacated = Vec::new();
    for n in 0..1000 {
        let filter = TopicFilter::new(format!("unknown/{n}/+/#"))?;
        assert!(!trie.unsubscribe(&filter, "client", None, &mut vacated));
    }
    assert!(vacated.is_empty());
    assert!(
        trie.root.is_empty(),
        "unsubscribing must not grow retained trie memory"
    );
    Ok(())
}

#[test]
fn removing_the_last_subscription_prunes_literal_and_plus_nodes()
-> Result<(), mqtt_proto::ProtoError> {
    let mut trie = Trie::new();
    for raw in ["a/+/#", "b/+/c", "/a/+"] {
        let filter = TopicFilter::new(raw)?;
        trie.subscribe(
            &filter,
            Sub {
                generation: 0,
                client_id: "client".into(),
                options: SubscribeOptions::new(mqtt_proto::QoS::AtMostOnce),
                shared_group: None,
            },
        );
        let mut vacated = Vec::new();
        assert!(trie.unsubscribe(&filter, "client", None, &mut vacated));
        assert!(vacated.is_empty());
        assert!(trie.root.is_empty(), "removed filter={raw}");
    }
    Ok(())
}
