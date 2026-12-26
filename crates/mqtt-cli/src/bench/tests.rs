#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::Counters;

#[test]
fn bench_topology_prefers_subscribers_then_fanout_then_connections() {
    use super::resolve_subscribers;
    use clap::Parser;

    fn bench(extra: &[&str]) -> super::BenchArgs {
        let mut argv = vec!["mqtt", "bench"];
        argv.extend_from_slice(extra);
        let cli = crate::Cli::try_parse_from(argv).expect("valid bench args");
        match cli.command {
            crate::Command::Bench(args) => args,
            _ => panic!("expected bench command"),
        }
    }

    assert_eq!(
        resolve_subscribers(&bench(&["--connections", "4"])).ok(),
        Some(4)
    );
    assert_eq!(
        resolve_subscribers(&bench(&["--connections", "4", "--fanout", "2"])).ok(),
        Some(2)
    );
    assert_eq!(
        resolve_subscribers(&bench(&[
            "--connections",
            "4",
            "--fanout",
            "2",
            "--subscribers",
            "2"
        ]))
        .ok(),
        Some(2)
    );
    assert_eq!(
        resolve_subscribers(&bench(&["--connections", "4", "--subscribers", "3"])).ok(),
        Some(3)
    );
    assert!(
        resolve_subscribers(&bench(&["--subscribers", "2", "--fanout", "3"])).is_err(),
        "mismatched subscribers and fanout must be rejected"
    );
    assert_eq!(
        resolve_subscribers(&bench(&[
            "--connections",
            "4",
            "--subscribers",
            "1",
            "--fanout",
            "1"
        ]))
        .ok(),
        Some(1)
    );
}

#[test]
fn qos0_slo_delivery_uses_actual_subscriber_topology() {
    // Historical anomaly: 124,980 published with 20 subscribers was compared with
    // a single-copy denominator, printing 1030.6%. The actual expected is 20x.
    assert_eq!(
        super::report::delivery_line(124_980, 1_288_007, 20),
        "delivered:     1288007  (51.5% of 2499600 expected)"
    );
    assert_eq!(
        super::report::delivery_line(124_980, 124_980, 1),
        "delivered:     124980  (100.0% of 124980 expected)"
    );
}

#[test]
fn zero_rate_hold_mode_resolves_zero_subscribers() {
    use super::resolve_subscribers;
    use clap::Parser;
    let cli = crate::Cli::try_parse_from([
        "mqtt",
        "bench",
        "--connections",
        "50000",
        "--subscribers",
        "0",
        "--fanout",
        "0",
        "--rate",
        "0",
    ])
    .expect("valid hold args");
    let crate::Command::Bench(args) = cli.command else {
        panic!("expected bench command");
    };
    assert_eq!(resolve_subscribers(&args).ok(), Some(0));
}

mod publisher;
mod subscriber;

#[test]
fn publisher_shares_preserve_the_worker_budget() {
    for (rate, connections) in [(10, 3), (2, 5), (10000, 1000), (u32::MAX, 2)] {
        let shares: Vec<_> = (0..connections)
            .map(|index| super::publisher_rate(rate, connections, index))
            .collect();
        assert_eq!(
            shares.iter().copied().map(u64::from).sum::<u64>(),
            u64::from(rate)
        );
        assert!(shares.iter().all(|share| share.abs_diff(shares[0]) <= 1));
    }
}

#[test]
fn missing_and_malformed_worker_counts_are_distinct_from_zero() {
    use super::workers::parse_u64_line;
    assert!(matches!(
        parse_u64_line("delivered: 0 (0%)", "delivered:"),
        Ok(0)
    ));
    assert!(parse_u64_line("published: 1", "delivered:").is_err());
    assert!(parse_u64_line("delivered: ?", "delivered:").is_err());
}

#[test]
fn latency_storage_stays_bounded_as_publications_accumulate() {
    let counters = Counters::new();
    let mut samples = counters
        .latencies
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    for value in 0..131_072 {
        samples.push(f64::from(value));
    }
    assert!(
        samples.len() <= 65_536,
        "sample storage grew to {}",
        samples.len()
    );
}

#[tokio::test]
async fn publisher_waits_for_connack_before_starting_duration()
-> Result<(), Box<dyn std::error::Error>> {
    use super::{PublisherCfg, Xorshift, bench_publisher};
    use crate::conn::{ClientConnection, ClientOptions};
    use std::{sync::Arc, time::Duration};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let connection = Arc::new(ClientConnection::resolve(
        Some(format!("mqtt://{}", listener.local_addr()?)),
        None,
        &ClientOptions::default(),
    )?);
    let mut publisher = tokio::spawn(bench_publisher(PublisherCfg {
        connection,
        rate: 1,
        duration: 1,
        payload: vec![1],
        qos: mqtt_proto::QoS::AtMostOnce,
        counters: Arc::new(Counters::new()),
        quiet: true,
        generate: false,
        worker: 0,
        rng: Box::new(Xorshift(1)),
        conn_index: 0,
    }));
    let (_stream, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept()).await??;
    let waiting = tokio::time::timeout(Duration::from_millis(1500), &mut publisher)
        .await
        .is_err();
    if waiting {
        publisher.abort();
        let _ = publisher.await;
    }
    assert!(
        waiting,
        "benchmark duration elapsed without receiving CONNACK"
    );
    Ok(())
}
