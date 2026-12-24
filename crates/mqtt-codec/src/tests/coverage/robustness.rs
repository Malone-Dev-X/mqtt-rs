use super::*;

/// Build N UserProperty values and encode with `properties_to_bytes`,
/// ensuring layout compatibility with `properties_from_bytes`. Fixture for the O(N²)
/// property-parsing DoS regression (NanoMQ GHSA-6mwg).
fn user_props_blob(n: usize) -> Vec<u8> {
    let mut p = Properties::new();
    for i in 0..n {
        p.insert(Property::UserProp(UserProperty {
            key: format!("k{i}"),
            value: format!("v{i}"),
        }))
        .unwrap();
    }
    properties_to_bytes(&p)
}

#[test]
fn decode_connect_1000_user_properties_ok() {
    // Functional regression: decode and retain all 1000 user properties.
    let blob = user_props_blob(1000);
    let p = properties_from_bytes(&blob).unwrap();
    assert_eq!(p.all(PropertyId::UserProperty).count(), 1000);
}

#[test]
fn decode_properties_linear_not_quadratic() {
    // Regression for O(N²) property-parsing DoS (NanoMQ GHSA-6mwg).
    // Properties::insert skips duplicate scans for multi-valued types (UserProperty; see
    // properties.rs insert's !id.allows_multiple() guard), so decoding N user
    // properties is O(N). An O(N²) regression (linear find including user properties)
    // costs ~100× for 10× input; use a 40× threshold (linear ~10× stays well below).
    fn decode_time(n: usize) -> std::time::Duration {
        let blob = user_props_blob(n);
        for _ in 0..2 {
            properties_from_bytes(&blob).unwrap(); // Warm up.
        }
        let start = std::time::Instant::now();
        for _ in 0..4 {
            properties_from_bytes(&blob).unwrap();
        }
        start.elapsed()
    }
    let t100 = decode_time(100);
    let t1000 = decode_time(1000);
    assert!(
        t1000 < t100 * 40,
        "O(N²) 退化：1000 user props 耗时 {t1000:?} ≥ 100 props 的 40×（{t100:?}）"
    );
}

/// Robustness (exhaustive boundaries): no panic for 256 first bytes and **all** truncated prefixes
/// of valid frames. Exhaustive prefixes expose out-of-bounds read/index/slice panics missed by random fuzz,
/// complementing random `proptests::decode_never_panics_on_arbitrary_bytes`.
#[test]
fn decode_no_panic_exhaustive_prefixes() {
    let t = TopicName::new("a/b/c").unwrap();
    // Rich valid-frame set: encode real wire bytes per version for exhaustive truncated prefixes.
    let samples: Vec<(ProtocolVersion, Vec<u8>)> = [
        (
            ProtocolVersion::V5,
            Packet::Publish(Publish {
                topic: t.clone(),
                packet_id: Some(PacketId(1)),
                qos: QoS::ExactlyOnce,
                dup: false,
                retain: true,
                payload: Bytes::from_static(b"payload"),
                props: Properties::new(),
            }),
        ),
        (
            ProtocolVersion::V5,
            Packet::Connect(Connect {
                protocol_version: ProtocolVersion::V5,
                client_id: "c".into(),
                clean_start: true,
                keep_alive: 60,
                username: Some("u".into()),
                password: Some(Bytes::from_static(b"p")),
                will: None,
                props: Properties::new(),
            }),
        ),
        (
            ProtocolVersion::V311,
            Packet::Publish(Publish {
                topic: t,
                packet_id: Some(PacketId(7)),
                qos: QoS::AtLeastOnce,
                dup: true,
                retain: false,
                payload: Bytes::from_static(b"xyz"),
                props: Properties::new(),
            }),
        ),
    ]
    .into_iter()
    .map(|(v, p)| {
        let mut b = BytesMut::new();
        encode_packet(&p, v, &mut b).expect("encode sample");
        (v, b.freeze().to_vec())
    })
    .collect();

    // ① Feed all 256 single first bytes (including invalid types 0x00/0x1x); no panic.
    for first in 0..=255u8 {
        for v in [ProtocolVersion::V311, ProtocolVersion::V5] {
            let mut buf = BytesMut::from([first].as_slice());
            let mut codec = MqttCodec::with_default_limit(v);
            let _ = codec.decode(&mut buf); // Must not panic.
        }
    }
    // ② Feed all 0..=len truncated prefixes of each valid frame; no panic (out-of-bounds reads/indexing).
    for (v, f) in &samples {
        let n = f.len();
        for len in 0..=n {
            let mut buf = BytesMut::from(&f[..len]);
            let mut codec = MqttCodec::with_default_limit(*v);
            let _ = codec.decode(&mut buf); // Must not panic.
        }
    }
}
