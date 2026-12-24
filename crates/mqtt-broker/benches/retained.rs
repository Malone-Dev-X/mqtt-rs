//! CodSpeed CPU benchmarks for the in-memory retained store.

use bytes::Bytes;
use mqtt_broker::{InMemoryRetainedStore, RetainedMessage, RetainedStore};
use mqtt_proto::{TopicFilter, TopicName};

const ENTRIES: usize = 1000;
const PAYLOAD_BYTES: usize = 1024;

fn fixture()
-> Result<(InMemoryRetainedStore, TopicName, RetainedMessage), Box<dyn std::error::Error>> {
    let store = InMemoryRetainedStore::default();
    let payload = Bytes::from(vec![42u8; PAYLOAD_BYTES]);
    for i in 0..ENTRIES {
        let topic = TopicName::new(format!("retained/{i}"))?;
        store.set(
            &topic,
            Some(RetainedMessage::new(topic.clone(), payload.clone(), 1)),
        )?;
    }
    let topic = TopicName::new("retained/0")?;
    let candidate = RetainedMessage::new(topic.clone(), Bytes::from(vec![7u8; PAYLOAD_BYTES]), 1);
    Ok((store, topic, candidate))
}

#[divan::bench]
fn matching_none(bencher: divan::Bencher) {
    bench_matching(bencher, "missing/#");
}

#[divan::bench]
fn matching_exact(bencher: divan::Bencher) {
    bench_matching(bencher, "retained/0");
}

#[divan::bench]
fn matching_wildcard(bencher: divan::Bencher) {
    bench_matching(bencher, "retained/+");
}

#[divan::bench]
fn matching_all(bencher: divan::Bencher) {
    bench_matching(bencher, "#");
}

fn bench_matching(bencher: divan::Bencher, filter: &str) {
    let Ok((store, _, _)) = fixture() else {
        std::process::exit(2);
    };
    let Ok(filter) = TopicFilter::new(filter) else {
        std::process::exit(2);
    };
    bencher.bench(|| {
        let Ok(messages) = store.matching(divan::black_box(&filter)) else {
            std::process::exit(2);
        };
        divan::black_box(messages)
    });
}

#[divan::bench]
fn can_set(bencher: divan::Bencher) {
    let Ok((store, topic, candidate)) = fixture() else {
        std::process::exit(2);
    };
    bencher.bench(|| {
        let Ok(fits) = store.can_set(divan::black_box(&topic), divan::black_box(&candidate)) else {
            std::process::exit(2);
        };
        divan::black_box(fits)
    });
}

fn main() {
    divan::main();
}
