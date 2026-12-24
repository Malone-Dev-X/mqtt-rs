//! CodSpeed CPU benchmarks for MQTT framing hot paths.

use bytes::{Bytes, BytesMut};
use mqtt_codec::{decode_bytes, encode_packet, encoded_packet_len};
use mqtt_proto::packet::{Packet, PacketId, Publish};
use mqtt_proto::properties::{Properties, Property, UserProperty};
use mqtt_proto::{ProtocolVersion, QoS, TopicName};

fn encode_fixture() -> Result<Packet, Box<dyn std::error::Error>> {
    let mut props = Properties::new();
    props.insert(Property::UserProp(UserProperty {
        key: "k".into(),
        value: "v".into(),
    }))?;
    Ok(Packet::Publish(Publish {
        topic: TopicName::new("a/b/c")?,
        packet_id: Some(PacketId(1)),
        qos: QoS::AtLeastOnce,
        dup: false,
        retain: true,
        payload: Bytes::from(vec![0u8; 1024]),
        props,
    }))
}

fn wire_fixture(packet: &Packet) -> Result<Bytes, Box<dyn std::error::Error>> {
    let mut wire = BytesMut::new();
    encode_packet(packet, ProtocolVersion::V5, &mut wire)?;
    Ok(wire.freeze())
}

#[divan::bench]
fn encode_publish_v5(bencher: divan::Bencher) {
    let Ok(packet) = encode_fixture() else {
        std::process::exit(2);
    };
    bencher
        .with_inputs(|| BytesMut::with_capacity(2048))
        .bench_refs(|dst| {
            dst.clear();
            if encode_packet(divan::black_box(&packet), ProtocolVersion::V5, dst).is_err() {
                std::process::exit(2);
            }
            divan::black_box(dst.len())
        });
}

#[divan::bench]
fn decode_publish_v5(bencher: divan::Bencher) {
    let Ok(packet) = encode_fixture() else {
        std::process::exit(2);
    };
    let Ok(wire) = wire_fixture(&packet) else {
        std::process::exit(2);
    };
    bencher.with_inputs(|| wire.clone()).bench_refs(|wire| {
        let decoded = decode_bytes(divan::black_box(wire), ProtocolVersion::V5);
        if !matches!(&decoded, Ok(Some(Packet::Publish(_)))) {
            std::process::exit(2);
        }
        decoded
    });
}

#[divan::bench]
fn encoded_len_publish_v5(bencher: divan::Bencher) {
    let Ok(packet) = encode_fixture() else {
        std::process::exit(2);
    };
    bencher.bench(|| {
        let len = match encoded_packet_len(divan::black_box(&packet), ProtocolVersion::V5) {
            Ok(len) => len,
            Err(_) => std::process::exit(2),
        };
        divan::black_box(len)
    });
}

fn main() {
    divan::main();
}
