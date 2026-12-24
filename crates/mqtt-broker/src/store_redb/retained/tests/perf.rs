use super::*;
use std::hint::black_box;

#[test]
#[ignore = "manual walltime observations, not a timing assertion"]
fn retained_quota_walltime_workloads() -> Result<(), Box<dyn std::error::Error>> {
    const ROUNDS: u32 = 30;
    for count in [1, 1_000] {
        for with_properties in [false, true] {
            let preparation = Instant::now();
            let mut retained = limited_store()?;
            retained.limits.max_entries = count;
            let mut candidate = RetainedMessage::new(
                TopicName::new("retained/0")?,
                Bytes::from(vec![42; 16_384]),
                1,
            );
            if with_properties {
                candidate
                    .properties
                    .insert(mqtt_proto::properties::Property::ContentType(
                        "application/json".into(),
                    ))?;
            }
            for i in 0..count {
                let mut message = candidate.clone();
                message.topic = TopicName::new(format!("retained/{i}"))?;
                retained.store.write(
                    RETAINED,
                    message.topic.as_str().into(),
                    Some(encode_retained(&message)),
                )?;
            }
            let topic = candidate.topic.clone();
            let mut rejected = candidate.clone();
            rejected.topic = TopicName::new("new/topic")?;
            println!(
                "quota entries={count} properties={with_properties} rounds={ROUNDS} preparation_ns={}",
                preparation.elapsed().as_nanos()
            );
            let start = Instant::now();
            for _ in 0..ROUNDS {
                assert!(retained.can_set(black_box(&topic), black_box(&candidate))?);
            }
            println!(
                "quota.accept ns_per_op={}",
                start.elapsed().as_nanos() / u128::from(ROUNDS)
            );
            let start = Instant::now();
            for _ in 0..ROUNDS {
                assert!(!retained.can_set(black_box(&rejected.topic), black_box(&rejected))?);
            }
            println!(
                "quota.reject_check ns_per_op={}",
                start.elapsed().as_nanos() / u128::from(ROUNDS)
            );
            let start = Instant::now();
            for _ in 0..ROUNDS {
                assert!(matches!(
                    retained.set(&rejected.topic, Some(rejected.clone())),
                    Err(BrokerError::RetainedQuota)
                ));
            }
            println!(
                "quota.reject_set ns_per_op={}",
                start.elapsed().as_nanos() / u128::from(ROUNDS)
            );
            assert!(retained.get(&rejected.topic)?.is_none());
            let start = Instant::now();
            for _ in 0..ROUNDS {
                retained.set(&topic, Some(candidate.clone()))?;
            }
            println!(
                "quota.replace ns_per_op={}",
                start.elapsed().as_nanos() / u128::from(ROUNDS)
            );
            let mut deletion_ns = 0;
            for _ in 0..ROUNDS {
                let start = Instant::now();
                retained.set(&topic, None)?;
                deletion_ns += start.elapsed().as_nanos();
                assert!(retained.get(&topic)?.is_none());
                retained.set(&topic, Some(candidate.clone()))?;
            }
            println!(
                "quota.delete ns_per_op={}",
                deletion_ns / u128::from(ROUNDS)
            );
            assert_eq!(retained.get(&topic)?, Some(candidate));
            assert_eq!(retained.matching(&TopicFilter::new("#")?)?.len(), count);
        }
    }
    Ok(())
}
