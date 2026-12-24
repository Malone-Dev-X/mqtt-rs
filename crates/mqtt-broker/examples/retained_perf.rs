//! Repeatable retained-store workloads with preparation outside measured operations.

#[cfg(feature = "redb-store")]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    use std::hint::black_box;
    use std::time::{Instant, SystemTime, UNIX_EPOCH};

    use bytes::Bytes;
    use mqtt_broker::store::RetainedMessage;
    use mqtt_broker::store_redb::open_redb_stores;
    use mqtt_proto::{TopicFilter, TopicName};

    let args: Vec<String> = std::env::args().collect();
    let count: usize = args.get(1).map_or(Ok(1_000), |v| v.parse())?;
    let payload_size: usize = args.get(2).map_or(Ok(16_384), |v| v.parse())?;
    let rounds: u32 = args.get(3).map_or(Ok(30), |v| v.parse())?;
    let with_properties = match args.get(5).map(String::as_str) {
        None | Some("empty") => false,
        Some("properties") => true,
        Some(_) => return Err("property mode must be empty or properties".into()),
    };
    let mut properties = mqtt_proto::properties::Properties::new();
    if with_properties {
        properties.insert(mqtt_proto::properties::Property::ContentType(
            "application/json".into(),
        ))?;
    }
    if rounds == 0 {
        return Err("rounds must be positive".into());
    }
    let temporary = args.get(4).is_none();
    let path = match args.get(4) {
        Some(path) => std::path::PathBuf::from(path),
        None => std::env::temp_dir().join(format!(
            "mqtt-retained-perf-{}-{}.redb",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        )),
    };
    let populate = !path.exists();
    let preparation = Instant::now();
    let (sessions, messages, retained) = open_redb_stores(&path)?;
    let payload = Bytes::from(vec![42; payload_size]);
    for i in 0..if populate { count } else { 0 } {
        let topic = TopicName::new(format!("retained/{i}"))?;
        retained.set(
            &topic,
            Some(
                RetainedMessage::new(topic.clone(), payload.clone(), 1)
                    .properties(properties.clone()),
            ),
        )?;
    }
    println!(
        "entries={count} payload={payload_size} rounds={rounds} properties={with_properties} preparation_ns={}",
        preparation.elapsed().as_nanos()
    );
    for (name, filter, expected) in [
        ("none", "missing/#", 0),
        ("exact", "retained/0", usize::from(count > 0)),
        ("wildcard", "retained/+", count),
        ("all", "#", count),
    ] {
        let filter = TopicFilter::new(filter)?;
        let warmup = retained.matching(&filter)?;
        assert_eq!(warmup.len(), expected);
        for message in &warmup {
            assert_eq!(message.payload, payload);
            assert_eq!(message.properties, properties);
            assert_eq!(message.qos, 1);
        }
        drop(warmup);
        let start = Instant::now();
        for _ in 0..rounds {
            let result = retained.matching(black_box(&filter))?;
            assert_eq!(result.len(), expected);
            black_box(result);
        }
        println!(
            "matching.{name} ns_per_op={}",
            start.elapsed().as_nanos() / u128::from(rounds)
        );
    }
    let topic = TopicName::new("retained/0")?;
    let candidate = RetainedMessage::new(topic.clone(), payload, 1).properties(properties);
    assert!(retained.can_set(&topic, &candidate)?);
    let start = Instant::now();
    for _ in 0..rounds {
        assert!(retained.can_set(black_box(&topic), black_box(&candidate))?);
    }
    println!(
        "quota.can_set ns_per_op={}",
        start.elapsed().as_nanos() / u128::from(rounds)
    );
    drop((retained, messages, sessions));
    if temporary {
        std::fs::remove_file(path)?;
    }
    Ok(())
}

#[cfg(not(feature = "redb-store"))]
fn main() {
    eprintln!("retained_perf requires --features redb-store");
}
