use super::*;

#[test]
fn legacy_publish_blob_restores_message_and_uses_packet_id_order()
-> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::temp_dir().join(format!("mqtt-legacy-{}.redb", rand::random::<u64>()));
    let store = RedbStore::open(&path)?;
    let path_publish = Publish::new(
        TopicName::new("legacy/data")?,
        Bytes::from_static(b"\xffQ\0payload"),
        QoS::ExactlyOnce,
    )
    .packet_id(Some(PacketId(65535)))
    .retain(true);
    store.write(
        OUTBOUND,
        key_client_pid("legacy", 65535),
        Some(encode_publish(&path_publish)),
    )?;
    let records = list(&store, "legacy")?;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].phase, OutboundPhase::AwaitingPubrec);
    assert_eq!(records[0].sequence, 65535);
    assert_eq!(records[0].publish.payload.as_ref(), b"\xffQ\0payload");
    assert!(records[0].publish.retain);
    drop(store);
    std::fs::remove_file(path)?;
    Ok(())
}
