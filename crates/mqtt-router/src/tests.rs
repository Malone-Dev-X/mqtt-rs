#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;
use mqtt_proto::QoS;

#[test]
fn stale_session_cleanup_preserves_new_generation_routes() {
    let router = Router::new(SharedStrategy::RoundRobin);
    let entry = SubscribeEntry {
        client_id: "same-id".into(),
        filter: TopicFilter::new("state/#").unwrap(),
        options: opts(QoS::AtLeastOnce),
        shared_group: None,
    };
    let topic = TopicName::new("state/will").unwrap();
    router.subscribe_with_generation(entry.clone(), 41);
    let old = router.recipients(&topic);
    router.subscribe_with_generation(entry, 42);
    router.unsubscribe_generation("same-id", 41);
    assert_eq!(old[0].generation, 41);
    assert_eq!(router.recipients(&topic)[0].generation, 42);
    router.unsubscribe_generation("same-id", 42);
    assert!(router.recipients(&topic).is_empty());
}

#[test]
fn generation_cleanup_only_removes_matching_indexed_subscriptions() {
    let router = Router::new(SharedStrategy::RoundRobin);
    router.subscribe_with_generation(
        SubscribeEntry {
            client_id: "same-id".into(),
            filter: TopicFilter::new("state/#").unwrap(),
            options: opts(QoS::AtLeastOnce),
            shared_group: None,
        },
        41,
    );
    router.subscribe_with_generation(
        SubscribeEntry {
            client_id: "same-id".into(),
            filter: TopicFilter::new("other/+").unwrap(),
            options: opts(QoS::AtLeastOnce),
            shared_group: None,
        },
        42,
    );
    router.unsubscribe_generation("same-id", 41);
    assert!(
        router
            .recipients(&TopicName::new("state/will").unwrap())
            .is_empty()
    );
    assert_eq!(
        router.recipients(&TopicName::new("other/x").unwrap()).len(),
        1
    );
    let remaining = router.client_subscriptions("same-id");
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].filter.as_str(), "other/+");
    router.unsubscribe_generation("same-id", 42);
    assert!(
        router
            .recipients(&TopicName::new("other/x").unwrap())
            .is_empty()
    );
    assert!(router.client_subscriptions("same-id").is_empty());
}

#[test]
fn shared_identity_includes_the_full_filter() {
    for strategy in [SharedStrategy::RoundRobin, SharedStrategy::Sticky] {
        let router = Router::new(strategy);
        for (filter, ids) in [
            ("jobs/#", ["hash-a", "hash-b"]),
            ("jobs/+", ["plus-a", "plus-b"]),
        ] {
            for id in ids {
                router.subscribe(SubscribeEntry {
                    client_id: id.into(),
                    filter: TopicFilter::new(filter).unwrap(),
                    options: opts(QoS::AtLeastOnce),
                    shared_group: Some("workers".into()),
                });
            }
        }
        for _ in 0..6 {
            let got = router.recipients(&TopicName::new("jobs/a").unwrap());
            assert_eq!(got.len(), 2);
            assert_eq!(
                got.iter()
                    .filter(|r| r.client_id.starts_with("hash-"))
                    .count(),
                1
            );
            assert_eq!(
                got.iter()
                    .filter(|r| r.client_id.starts_with("plus-"))
                    .count(),
                1
            );
        }
    }
}

fn opts(qos: QoS) -> SubscribeOptions {
    SubscribeOptions::new(qos)
}

#[test]
fn exact_and_literal_traversal() {
    let r = Router::new(SharedStrategy::RoundRobin);
    r.subscribe(SubscribeEntry {
        client_id: "a".into(),
        filter: TopicFilter::new("sensors/1/temp").unwrap(),
        options: opts(QoS::AtMostOnce),
        shared_group: None,
    });
    let topic = TopicName::new("sensors/1/temp").unwrap();
    let got = r.recipients(&topic);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].client_id, "a");
    // No match.
    let other = TopicName::new("sensors/2/temp").unwrap();
    assert!(r.recipients(&other).is_empty());
}

#[test]
fn plus_matches_single_layer_including_empty() {
    let r = Router::new(SharedStrategy::RoundRobin);
    r.subscribe(SubscribeEntry {
        client_id: "p".into(),
        filter: TopicFilter::new("sensors/+/temp").unwrap(),
        options: opts(QoS::AtLeastOnce),
        shared_group: None,
    });
    assert_eq!(
        r.recipients(&TopicName::new("sensors/1/temp").unwrap())
            .len(),
        1
    );
    // Empty levels also match.
    assert_eq!(
        r.recipients(&TopicName::new("sensors//temp").unwrap())
            .len(),
        1
    );
    // Multiple levels do not match.
    assert!(
        r.recipients(&TopicName::new("sensors/1/x/temp").unwrap())
            .is_empty()
    );
}

#[test]
fn hash_matches_parent_itself_and_deep() {
    let r = Router::new(SharedStrategy::RoundRobin);
    r.subscribe(SubscribeEntry {
        client_id: "h".into(),
        filter: TopicFilter::new("a/#").unwrap(),
        options: opts(QoS::AtLeastOnce),
        shared_group: None,
    });
    assert_eq!(r.recipients(&TopicName::new("a").unwrap()).len(), 1);
    assert_eq!(r.recipients(&TopicName::new("a/b").unwrap()).len(), 1);
    assert_eq!(r.recipients(&TopicName::new("a/b/c/d").unwrap()).len(), 1);
    assert!(r.recipients(&TopicName::new("b").unwrap()).is_empty());
}

#[test]
fn system_topic_immune_to_leading_wildcards() {
    let r = Router::new(SharedStrategy::RoundRobin);
    r.subscribe(SubscribeEntry {
        client_id: "s1".into(),
        filter: TopicFilter::new("+/metrics").unwrap(),
        options: opts(QoS::AtLeastOnce),
        shared_group: None,
    });
    r.subscribe(SubscribeEntry {
        client_id: "s2".into(),
        filter: TopicFilter::new("#").unwrap(),
        options: opts(QoS::AtLeastOnce),
        shared_group: None,
    });
    r.subscribe(SubscribeEntry {
        client_id: "s3".into(),
        filter: TopicFilter::new("$SYS/#").unwrap(),
        options: opts(QoS::AtLeastOnce),
        shared_group: None,
    });
    let sys = TopicName::new("$SYS/broker/metrics").unwrap();
    let got = r.recipients(&sys);
    // $SYS/# matches; +/metrics and # do not (first-level wildcard immunity).
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].client_id, "s3");
}

#[test]
fn share_group_round_robin_picks_one() {
    let r = Router::new(SharedStrategy::RoundRobin);
    let filter = TopicFilter::new("job/#").unwrap();
    for id in ["w1", "w2", "w3"] {
        r.subscribe(SubscribeEntry {
            client_id: id.into(),
            filter: filter.clone(),
            options: opts(QoS::ExactlyOnce),
            shared_group: Some("workers".into()),
        });
    }
    let topic = TopicName::new("job/1").unwrap();
    // Exactly one group member per delivery.
    for _ in 0..6 {
        let got = r.recipients(&topic);
        assert_eq!(got.len(), 1);
    }
}

#[test]
fn share_groups_advance_independent_cursors() {
    // Two groups with different sizes must not share one round-robin counter.
    let r = Router::new(SharedStrategy::RoundRobin);
    let filter = TopicFilter::new("job/#").unwrap();
    for id in ["a1", "a2", "b1", "b2", "b3"] {
        let group = if id.starts_with('a') { "a" } else { "b" };
        r.subscribe(SubscribeEntry {
            client_id: id.into(),
            filter: filter.clone(),
            options: opts(QoS::AtMostOnce),
            shared_group: Some(group.into()),
        });
    }
    let topic = TopicName::new("job/1").unwrap();
    let mut a = Vec::new();
    let mut b = Vec::new();
    for _ in 0..6 {
        for recipient in r.recipients(&topic) {
            if recipient.client_id.starts_with('a') {
                a.push(recipient.client_id);
            } else {
                b.push(recipient.client_id);
            }
        }
    }
    // Each group cycles through its own members at its own length.
    assert_eq!(a, ["a1", "a2", "a1", "a2", "a1", "a2"]);
    assert_eq!(b, ["b1", "b2", "b3", "b1", "b2", "b3"]);
}

#[test]
fn share_group_sticky_deterministic() {
    let r = Router::new(SharedStrategy::Sticky);
    let filter = TopicFilter::new("job/#").unwrap();
    for id in ["w1", "w2", "w3"] {
        r.subscribe(SubscribeEntry {
            client_id: id.into(),
            filter: filter.clone(),
            options: opts(QoS::ExactlyOnce),
            shared_group: Some("workers".into()),
        });
    }
    let topic = TopicName::new("job/1").unwrap();
    let a = r.recipients(&topic);
    let b = r.recipients(&topic);
    assert_eq!(a.len(), 1);
    assert_eq!(a[0].client_id, b[0].client_id);
}

#[test]
fn share_coexists_with_normal_fanout() {
    let r = Router::new(SharedStrategy::RoundRobin);
    r.subscribe(SubscribeEntry {
        client_id: "n1".into(),
        filter: TopicFilter::new("job/#").unwrap(),
        options: opts(QoS::AtLeastOnce),
        shared_group: None,
    });
    for id in ["w1", "w2"] {
        r.subscribe(SubscribeEntry {
            client_id: id.into(),
            filter: TopicFilter::new("job/#").unwrap(),
            options: opts(QoS::ExactlyOnce),
            shared_group: Some("workers".into()),
        });
    }
    let got = r.recipients(&TopicName::new("job/1").unwrap());
    // 1 normal + 1 selected shared recipient.
    assert_eq!(got.len(), 2);
    assert!(got.iter().any(|x| x.client_id == "n1"));
}

#[test]
fn unsubscribe_and_unsubscribe_all() {
    let r = Router::new(SharedStrategy::RoundRobin);
    let f = TopicFilter::new("a/#").unwrap();
    r.subscribe(SubscribeEntry {
        client_id: "a".into(),
        filter: f.clone(),
        options: opts(QoS::AtLeastOnce),
        shared_group: None,
    });
    assert_eq!(r.recipients(&TopicName::new("a/b").unwrap()).len(), 1);
    assert!(r.unsubscribe(&f, "a", None));
    assert!(r.recipients(&TopicName::new("a/b").unwrap()).is_empty());
    assert!(r.client_filters("a").is_empty());
    // Clean up.
    r.subscribe(SubscribeEntry {
        client_id: "z".into(),
        filter: f.clone(),
        options: opts(QoS::AtLeastOnce),
        shared_group: None,
    });
    r.subscribe(SubscribeEntry {
        client_id: "other".into(),
        filter: f.clone(),
        options: opts(QoS::AtLeastOnce),
        shared_group: None,
    });
    r.unsubscribe_all("z");
    assert!(r.client_filters("z").is_empty());
    assert_eq!(r.client_filters("other"), ["a/#"]);
    assert_eq!(r.recipients(&TopicName::new("a/b").unwrap()).len(), 1);
}

#[test]
fn no_local_flag_carried_in_result() {
    let r = Router::new(SharedStrategy::RoundRobin);
    r.subscribe(SubscribeEntry {
        client_id: "nl".into(),
        filter: TopicFilter::new("t").unwrap(),
        options: SubscribeOptions::new(QoS::AtLeastOnce)
            .no_local()
            .retain_as_published()
            .retain_handling(2)
            .subscription_id(7),
        shared_group: None,
    });
    let got = r.recipients(&TopicName::new("t").unwrap());
    assert_eq!(got.len(), 1);
    assert!(got[0].options.no_local);
    assert!(got[0].options.retain_as_published);
    assert_eq!(got[0].options.retain_handling, 2);
    assert_eq!(got[0].sub_ids, vec![7]);
}

#[test]
fn overlapping_subscriptions_aggregate_sub_ids() {
    let r = Router::new(SharedStrategy::RoundRobin);
    r.subscribe(SubscribeEntry {
        client_id: "m".into(),
        filter: TopicFilter::new("a/+").unwrap(),
        options: SubscribeOptions::new(QoS::AtLeastOnce).subscription_id(1),
        shared_group: None,
    });
    r.subscribe(SubscribeEntry {
        client_id: "m".into(),
        filter: TopicFilter::new("a/#").unwrap(),
        options: SubscribeOptions::new(QoS::ExactlyOnce).subscription_id(2),
        shared_group: None,
    });
    let got = r.recipients(&TopicName::new("a/b").unwrap());
    // Two matching filters for one client → one delivery (all identifiers + max QoS).
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].client_id, "m");
    assert_eq!(got[0].options.qos, QoS::ExactlyOnce);
    assert_eq!(got[0].sub_ids.len(), 2);
    assert!(got[0].sub_ids.contains(&1));
    assert!(got[0].sub_ids.contains(&2));
}

/// Hot-path reuse: `match_into` reuses the same `RecipientBuffers` across calls;
/// results must match `recipients()` without state leaking across calls.
#[test]
fn match_into_reuses_buffer_correctly() {
    let r = Router::new(SharedStrategy::RoundRobin);
    for cid in ["a", "b", "c"] {
        r.subscribe(SubscribeEntry {
            client_id: cid.into(),
            filter: TopicFilter::new("dev/+/temp").unwrap(),
            options: opts(QoS::AtMostOnce),
            shared_group: None,
        });
    }
    let mut buf = RecipientBuffers::new();
    // First call: 3 recipients.
    let first = r.match_into(&TopicName::new("dev/1/temp").unwrap(), &mut buf);
    assert_eq!(first.len(), 3);
    // Reuse buffers for the same topic: still 3, without stale state.
    let second = r.match_into(&TopicName::new("dev/2/temp").unwrap(), &mut buf);
    assert_eq!(second.len(), 3);
    // Unmatched topic: empty results prove matches/out/normal/shared were cleared for reuse.
    let empty = r.match_into(&TopicName::new("x/y/z").unwrap(), &mut buf);
    assert!(empty.is_empty());
    // Original topic again: still 3 (buffers refill correctly after empty results).
    let again = r.match_into(&TopicName::new("dev/3/temp").unwrap(), &mut buf);
    assert_eq!(again.len(), 3);
    // Equivalent to `recipients()` (reused versus allocated buffers).
    let alloc_path = r.recipients(&TopicName::new("dev/9/temp").unwrap());
    assert_eq!(alloc_path.len(), 3);
}

/// Session persistence: `client_filters` rebuilds client filters (literal/+/#).
#[test]
fn client_filters_lists_all_subscriptions() {
    let r = Router::new(SharedStrategy::RoundRobin);
    let sub = |cid: &str, filter: &str, qos: QoS, shared: Option<String>| {
        r.subscribe(SubscribeEntry {
            client_id: cid.into(),
            filter: TopicFilter::new(filter).unwrap(),
            options: opts(qos),
            shared_group: shared,
        })
    };
    sub("c", "sensors/+/temp", QoS::AtLeastOnce, None);
    sub("c", "a/#", QoS::ExactlyOnce, None);
    sub("c", "exact/topic", QoS::AtMostOnce, None);
    sub("other", "sensors/+/temp", QoS::AtLeastOnce, None);

    let filters = r.client_filters("c");
    assert!(filters.contains(&"sensors/+/temp".to_string()));
    assert!(filters.contains(&"a/#".to_string()));
    assert!(filters.contains(&"exact/topic".to_string()));
    // Return only this client's filters, excluding other.
    assert_eq!(
        r.client_filters("other"),
        vec!["sensors/+/temp".to_string()]
    );
}

/// `unsubscribe` for non-`#` filters exercises the subs bucket (non-hash Trie branch).
#[test]
fn unsubscribe_non_hash_filter() {
    let r = Router::new(SharedStrategy::RoundRobin);
    let f = TopicFilter::new("dev/1").unwrap();
    r.subscribe(SubscribeEntry {
        client_id: "u".into(),
        filter: f.clone(),
        options: opts(QoS::AtLeastOnce),
        shared_group: None,
    });
    assert_eq!(r.recipients(&TopicName::new("dev/1").unwrap()).len(), 1);
    assert!(r.unsubscribe(&f, "u", None));
    assert!(r.recipients(&TopicName::new("dev/1").unwrap()).is_empty());
}

/// `unsubscribe_all` prunes `+` nodes (plus branch and empty plus set to None).
#[test]
fn unsubscribe_all_prunes_plus_nodes() {
    let r = Router::new(SharedStrategy::RoundRobin);
    r.subscribe(SubscribeEntry {
        client_id: "u".into(),
        filter: TopicFilter::new("dev/+").unwrap(),
        options: opts(QoS::AtLeastOnce),
        shared_group: None,
    });
    assert_eq!(r.recipients(&TopicName::new("dev/1").unwrap()).len(), 1);
    r.unsubscribe_all("u");
    assert!(r.recipients(&TopicName::new("dev/1").unwrap()).is_empty());
}

/// Two matches for one client, higher QoS second → upgrade aggregate QoS (resolve_into branch).
#[test]
fn same_client_qos_upgrade_in_aggregation() {
    let r = Router::new(SharedStrategy::RoundRobin);
    r.subscribe(SubscribeEntry {
        client_id: "u".into(),
        filter: TopicFilter::new("dev/1").unwrap(),
        options: SubscribeOptions::new(QoS::AtMostOnce).subscription_id(1),
        shared_group: None,
    });
    r.subscribe(SubscribeEntry {
        client_id: "u".into(),
        filter: TopicFilter::new("dev/+").unwrap(),
        options: SubscribeOptions::new(QoS::ExactlyOnce).subscription_id(2),
        shared_group: None,
    });
    let got = r.recipients(&TopicName::new("dev/1").unwrap());
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].options.qos, QoS::ExactlyOnce);
    assert_eq!(got[0].sub_ids.len(), 2);
}

/// Sticky selection deterministically chooses a shared-group member by topic hash (resolve_into).
#[test]
fn shared_subscription_picks_one_member() {
    let r = Router::new(SharedStrategy::Sticky);
    for id in ["w1", "w2", "w3"] {
        r.subscribe(SubscribeEntry {
            client_id: id.into(),
            filter: TopicFilter::new("job/#").unwrap(),
            options: opts(QoS::ExactlyOnce),
            shared_group: Some("g".into()),
        });
    }
    let got = r.recipients(&TopicName::new("job/42").unwrap());
    assert_eq!(got.len(), 1);
    assert!(matches!(got[0].client_id.as_str(), "w1" | "w2" | "w3"));
    // Deterministic: the same topic selects the same member again.
    let got2 = r.recipients(&TopicName::new("job/42").unwrap());
    assert_eq!(got[0].client_id, got2[0].client_id);
}

#[test]
fn client_filters_reconstructs_shared_wire_string() {
    let r = Router::new(SharedStrategy::RoundRobin);
    let filter = TopicFilter::new("job/#").unwrap();
    r.subscribe(SubscribeEntry {
        client_id: "w1".into(),
        filter: filter.clone(),
        options: opts(QoS::AtMostOnce),
        shared_group: Some("workers".into()),
    });
    r.subscribe(SubscribeEntry {
        client_id: "w1".into(),
        filter: TopicFilter::new("plain/topic").unwrap(),
        options: opts(QoS::AtMostOnce),
        shared_group: None,
    });
    let filters = r.client_filters("w1");
    // Restore shared subscriptions to the client's original wire string; normal filters unchanged.
    assert!(
        filters.iter().any(|f| f == "$share/workers/job/#"),
        "shared wire string: {filters:?}"
    );
    assert!(
        filters.iter().any(|f| f == "plain/topic"),
        "plain filter kept: {filters:?}"
    );
    assert_eq!(filters.len(), 2, "{filters:?}");
}
