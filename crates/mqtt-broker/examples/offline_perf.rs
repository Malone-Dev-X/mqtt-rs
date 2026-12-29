//! Repeatable redb offline-queue fill and replay workloads.

#[cfg(feature = "redb-store")]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    use std::time::{Instant, SystemTime, UNIX_EPOCH};

    use bytes::Bytes;
    use mqtt_broker::store::OfflineLimits;
    use mqtt_broker::store_redb::open_redb_stores;
    use mqtt_proto::{Message, QoS, TopicName};

    let args: Vec<String> = std::env::args().collect();
    let count: usize = args.get(1).map_or(Ok(1_000), |v| v.parse())?;
    let payload_size: usize = args.get(2).map_or(Ok(1_024), |v| v.parse())?;
    let rounds: u32 = args.get(3).map_or(Ok(1), |v| v.parse())?;
    if count == 0 || rounds == 0 {
        return Err("count and rounds must be positive".into());
    }
    let path = std::env::temp_dir().join(format!(
        "mqtt-offline-perf-{}-{}.redb",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    ));
    let open_start = Instant::now();
    let (sessions, messages, retained) = open_redb_stores(&path)?;
    let open_ns = open_start.elapsed().as_nanos();
    let payload = Bytes::from(vec![42; payload_size]);
    let limits = OfflineLimits {
        max_entries: count,
        max_bytes: usize::MAX,
        drop_old: false,
    };
    let mut fill_ns = 0u128;
    let mut replay_ns = 0u128;
    for round in 0..rounds {
        messages.clear_offline("receiver")?;
        let start = Instant::now();
        for i in 0..count {
            let topic = TopicName::new(format!("offline/{round}/{i}"))?;
            let message = Message::new(topic, payload.clone(), QoS::AtLeastOnce);
            assert!(messages.enqueue_offline("receiver", &message, None, limits)?);
        }
        fill_ns += start.elapsed().as_nanos();
        let start = Instant::now();
        let mut replayed = 0usize;
        while let Some(entry) = messages.next_offline("receiver")? {
            assert!(messages.promote_offline("receiver", entry.sequence, None)?);
            replayed += 1;
        }
        replay_ns += start.elapsed().as_nanos();
        assert_eq!(replayed, count);
    }
    println!("entries={count} payload={payload_size} rounds={rounds} open_ns={open_ns}");
    println!(
        "offline.fill ns_per_op={}",
        fill_ns / u128::from(rounds) / count as u128
    );
    println!(
        "offline.replay ns_per_op={}",
        replay_ns / u128::from(rounds) / count as u128
    );
    drop((sessions, messages, retained));
    std::fs::remove_file(path)?;
    Ok(())
}

#[cfg(not(feature = "redb-store"))]
fn main() {
    eprintln!("offline_perf requires --features redb-store");
}
