use super::*;
use crate::SharedStrategy;
use crate::trie::Match;
use crate::{SubscribeEntry, TopicFilter};
use mqtt_proto::{QoS, SubscribeOptions};

#[test]
fn equal_qos_keeps_first_options_and_duplicate_identifiers_across_buffer_reuse()
-> Result<(), Box<dyn std::error::Error>> {
    let router = Router::new(SharedStrategy::RoundRobin);
    let first = SubscribeOptions::new(QoS::AtLeastOnce)
        .no_local()
        .subscription_id(7);
    let later = SubscribeOptions::new(QoS::AtLeastOnce)
        .no_local()
        .retain_handling(1)
        .subscription_id(7);
    let recipient = |options| Recipient {
        client_id: "same".into(),
        generation: 42,
        options,
        sub_ids: vec![7],
    };
    let topic = TopicName::new("a")?;
    let mut buffers = RecipientBuffers::new();
    buffers.matches = vec![
        Match::Normal(recipient(first)),
        Match::Normal(recipient(later)),
    ];
    router.resolve_into(&topic, &mut buffers);
    let result = buffers.take_recipients();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].options, first);
    assert_eq!(result[0].sub_ids, [7, 7]);
    assert!(buffers.normal.is_empty());
    assert!(buffers.shared.is_empty());
    assert!(router.match_into(&topic, &mut buffers).is_empty());
    buffers.matches = vec![
        Match::Normal(recipient(later)),
        Match::Normal(recipient(first)),
    ];
    router.resolve_into(&topic, &mut buffers);
    let result = buffers.take_recipients();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].options, later);
    assert_eq!(result[0].sub_ids, [7, 7]);
    Ok(())
}

#[test]
fn empty_and_single_normal_resolution_preserve_fields_across_buffer_reuse()
-> Result<(), Box<dyn std::error::Error>> {
    let router = Router::new(SharedStrategy::RoundRobin);
    let topic = TopicName::new("solo/topic")?;
    let mut buffers = RecipientBuffers::new();
    assert!(router.match_into(&topic, &mut buffers).is_empty());
    assert!(buffers.take_recipients().is_empty());
    assert!(router.recipients(&topic).is_empty());

    router.subscribe(SubscribeEntry {
        client_id: "solo".into(),
        filter: TopicFilter::new("solo/+")?,
        options: SubscribeOptions::new(QoS::ExactlyOnce).subscription_id(11),
        shared_group: None,
    });
    let first = router.match_into(&topic, &mut buffers);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].client_id, "solo");
    assert_eq!(first[0].generation, 0);
    assert_eq!(first[0].options.qos, QoS::ExactlyOnce);
    assert_eq!(first[0].sub_ids, [11]);
    let owned = buffers.take_recipients();
    assert_eq!(owned[0].client_id, "solo");
    let again = router.recipients(&topic);
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].sub_ids, [11]);
    Ok(())
}

#[test]
fn shared_filter_replacement_keeps_full_filter_and_latest_options()
-> Result<(), Box<dyn std::error::Error>> {
    let router = Router::new(SharedStrategy::RoundRobin);
    let filter = TopicFilter::new("a/+/#")?;
    let topic = TopicName::new("a/b/c")?;
    router.subscribe(SubscribeEntry {
        client_id: "worker".into(),
        filter: filter.clone(),
        options: SubscribeOptions::new(QoS::AtMostOnce).subscription_id(1),
        shared_group: Some("g".into()),
    });
    let first = router.recipients(&topic);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].options.qos, QoS::AtMostOnce);
    assert_eq!(first[0].sub_ids, [1]);
    assert_eq!(
        router.client_subscriptions("worker")[0].filter.as_str(),
        "$share/g/a/+/#"
    );

    router.subscribe(SubscribeEntry {
        client_id: "worker".into(),
        filter,
        options: SubscribeOptions::new(QoS::ExactlyOnce).subscription_id(2),
        shared_group: Some("g".into()),
    });
    let second = router.recipients(&topic);
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].options.qos, QoS::ExactlyOnce);
    assert_eq!(second[0].sub_ids, [2]);
    let stored = router.client_subscriptions("worker");
    assert_eq!(stored.len(), 1);
    assert_eq!(
        stored[0].options,
        SubscribeOptions::new(QoS::ExactlyOnce).subscription_id(2)
    );
    Ok(())
}

#[test]
fn shared_matching_handles_empty_wildcard_and_hash_levels() -> Result<(), Box<dyn std::error::Error>>
{
    for (filter, topic) in [("a/+/#", "a//c"), ("a/#", "a//c"), ("+/+/+", "a//c")] {
        for strategy in [SharedStrategy::RoundRobin, SharedStrategy::Sticky] {
            let router = Router::new(strategy);
            router.subscribe(SubscribeEntry {
                client_id: "worker".into(),
                filter: TopicFilter::new(filter)?,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
                shared_group: Some("g".into()),
            });
            let got = router.recipients(&TopicName::new(topic)?);
            assert_eq!(got.len(), 1, "{strategy:?} {filter} {topic}");
            assert_eq!(got[0].client_id, "worker");
        }
    }
    Ok(())
}

#[test]
fn shared_round_robin_counters_clear_when_group_empties() -> Result<(), Box<dyn std::error::Error>>
{
    let router = Router::new(SharedStrategy::RoundRobin);
    let filter = TopicFilter::new("jobs/+")?;
    let key = ("workers".to_owned(), filter.as_str().to_owned());
    for client in ["a", "b"] {
        router.subscribe(SubscribeEntry {
            client_id: client.into(),
            filter: filter.clone(),
            options: SubscribeOptions::new(QoS::AtLeastOnce),
            shared_group: Some("workers".into()),
        });
    }
    let topic = TopicName::new("jobs/1")?;
    assert_eq!(router.recipients(&topic).len(), 1);
    assert_eq!(router.recipients(&topic).len(), 1);
    assert_eq!(router.rr_counters.lock().get(&key), Some(&2));

    // Removing one member keeps the group's cursor.
    assert!(router.unsubscribe(&filter, "a", Some("workers")));
    assert_eq!(router.rr_counters.lock().get(&key), Some(&2));
    // Removing the last member releases the cursor entry.
    assert!(router.unsubscribe(&filter, "b", Some("workers")));
    assert!(!router.rr_counters.lock().contains_key(&key));
    Ok(())
}

#[test]
fn shared_counters_clear_on_session_cleanup_paths() -> Result<(), Box<dyn std::error::Error>> {
    let router = Router::new(SharedStrategy::RoundRobin);
    let filter = TopicFilter::new("jobs/#")?;
    let key = ("workers".to_owned(), filter.as_str().to_owned());
    router.subscribe(SubscribeEntry {
        client_id: "all".into(),
        filter: filter.clone(),
        options: SubscribeOptions::new(QoS::AtLeastOnce),
        shared_group: Some("workers".into()),
    });
    router.subscribe_with_generation(
        SubscribeEntry {
            client_id: "old".into(),
            filter: filter.clone(),
            options: SubscribeOptions::new(QoS::AtLeastOnce),
            shared_group: Some("workers".into()),
        },
        7,
    );
    let topic = TopicName::new("jobs/x")?;
    assert_eq!(router.recipients(&topic).len(), 1);
    assert!(router.rr_counters.lock().contains_key(&key));

    router.unsubscribe_all("all");
    assert!(router.rr_counters.lock().contains_key(&key));
    router.unsubscribe_generation("old", 7);
    assert!(!router.rr_counters.lock().contains_key(&key));
    Ok(())
}

#[test]
fn conflicting_delivery_options_split_recipients() -> Result<(), Box<dyn std::error::Error>> {
    let router = Router::new(SharedStrategy::RoundRobin);
    for (filter, options) in [
        ("nl/#", SubscribeOptions::new(QoS::AtLeastOnce).no_local()),
        ("nl/+", SubscribeOptions::new(QoS::AtLeastOnce)),
        (
            "rap/#",
            SubscribeOptions::new(QoS::AtLeastOnce).retain_as_published(),
        ),
        ("rap/+", SubscribeOptions::new(QoS::AtLeastOnce)),
    ] {
        router.subscribe(SubscribeEntry {
            client_id: "same".into(),
            filter: TopicFilter::new(filter)?,
            options,
            shared_group: None,
        });
    }
    let no_local = router.recipients(&TopicName::new("nl/x")?);
    assert_eq!(no_local.len(), 2);
    assert_eq!(
        no_local
            .iter()
            .filter(|recipient| recipient.options.no_local)
            .count(),
        1
    );
    let retain_as_published = router.recipients(&TopicName::new("rap/x")?);
    assert_eq!(retain_as_published.len(), 2);
    assert_eq!(
        retain_as_published
            .iter()
            .filter(|recipient| recipient.options.retain_as_published)
            .count(),
        1
    );
    Ok(())
}

#[test]
fn sticky_shared_selection_keeps_counters_empty() -> Result<(), Box<dyn std::error::Error>> {
    let router = Router::new(SharedStrategy::Sticky);
    for client in ["a", "b"] {
        router.subscribe(SubscribeEntry {
            client_id: client.into(),
            filter: TopicFilter::new("jobs/+")?,
            options: SubscribeOptions::new(QoS::AtLeastOnce),
            shared_group: Some("workers".into()),
        });
    }
    let topic = TopicName::new("jobs/1")?;
    for _ in 0..4 {
        assert_eq!(router.recipients(&topic).len(), 1);
    }
    assert!(router.rr_counters.lock().is_empty());
    Ok(())
}
