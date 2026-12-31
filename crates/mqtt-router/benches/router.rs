//! CodSpeed CPU benchmarks for routing hot paths.

use mqtt_proto::QoS;
use mqtt_proto::packet::SubscribeOptions;
use mqtt_proto::topic::{TopicFilter, TopicName};
use mqtt_router::{RecipientBuffers, Router, SharedStrategy, SubscribeEntry};

fn recipients_fixture() -> Result<(Router, TopicName), Box<dyn std::error::Error>> {
    let router = Router::new(SharedStrategy::RoundRobin);
    for i in 0..1000 {
        let filters = [
            TopicFilter::new(format!("dev/{i}/temp"))?,
            TopicFilter::new(format!("dev/{i}/+/humidity"))?,
            TopicFilter::new("groupA/dev/+/temp")?,
        ];
        for filter in filters {
            router.subscribe(SubscribeEntry {
                client_id: format!("c{i}"),
                filter,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
                shared_group: None,
            });
        }
    }
    Ok((router, TopicName::new("dev/42/temp")?))
}

fn shared_fixture() -> Result<(Router, TopicName), Box<dyn std::error::Error>> {
    let router = Router::new(SharedStrategy::RoundRobin);
    for group in 0..64 {
        for member in 0..4 {
            router.subscribe(SubscribeEntry {
                client_id: format!("w{group}-{member}"),
                filter: TopicFilter::new("jobs/+")?,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
                shared_group: Some(format!("g{group}")),
            });
        }
    }
    Ok((router, TopicName::new("jobs/42")?))
}

#[divan::bench]
fn fanout_fixture() -> Result<(Router, TopicName), Box<dyn std::error::Error>> {
    let router = Router::new(SharedStrategy::RoundRobin);
    for i in 0..64 {
        router.subscribe(SubscribeEntry {
            client_id: format!("fanout-{i}"),
            filter: TopicFilter::new("fanout/+")?,
            options: SubscribeOptions::new(QoS::AtLeastOnce),
            shared_group: None,
        });
    }
    Ok((router, TopicName::new("fanout/42")?))
}

#[divan::bench]
fn recipients_1000_filters(bencher: divan::Bencher) {
    let Ok((router, target)) = recipients_fixture() else {
        std::process::exit(2);
    };
    bencher.bench(|| divan::black_box(router.recipients(divan::black_box(&target))));
}

#[divan::bench]
fn normal_fanout_64(bencher: divan::Bencher) {
    let Ok((router, target)) = fanout_fixture() else {
        std::process::exit(2);
    };
    bencher
        .with_inputs(RecipientBuffers::new)
        .bench_refs(|buf| {
            let recipients = router.match_into(divan::black_box(&target), buf);
            if recipients.len() != 64 {
                std::process::exit(2);
            }
            divan::black_box(recipients.len())
        });
}

#[divan::bench]
fn shared_round_robin_64x4(bencher: divan::Bencher) {
    let Ok((router, target)) = shared_fixture() else {
        std::process::exit(2);
    };
    bencher.bench(|| divan::black_box(router.recipients(divan::black_box(&target))));
}

fn main() {
    divan::main();
}
