use super::*;

#[test]
fn offline_queue_survives_crash_before_and_after_partial_ack() {
    let fixture = Fixture::new();
    let (first, mut reader) = fixture.start(false);
    reader.write_all(b"\x82\x09\0\x02\0\x04disk\x01").unwrap();
    assert_eq!(packet(&mut reader), (0x90, vec![0, 2, 1]));
    drop(first);

    // Start without reconnecting the subscriber. Only the disk snapshot knows its filter.
    let address = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let second = Broker::start(&fixture.config, &format!("mqtt://{address}"));
    let mut writer = connect(&address.to_string(), b"pub", true, false);
    for id in [1, 2] {
        let mut publish = *b"\x32\x09\0\x04disk\0\0\0";
        publish[9] = id;
        publish[10] = id;
        writer.write_all(&publish).unwrap();
        assert_eq!(packet(&mut writer), (0x40, vec![0, id]));
    }
    drop(second);

    let (third, mut reader) = fixture.start(true);
    let mut ids = Vec::new();
    for payload in [1, 2] {
        let (header, body) = packet(&mut reader);
        assert_eq!(header, 0x32);
        assert_eq!(&body[..6], b"\0\x04disk");
        assert_eq!(&body[8..], &[payload]);
        ids.push([body[6], body[7]]);
    }
    assert_ne!(ids[0], ids[1]);
    reader
        .write_all(&[0x40, 2, ids[0][0], ids[0][1], 0xc0, 0])
        .unwrap();
    assert_eq!(packet(&mut reader), (0xd0, vec![]));
    drop(third);

    let (_fourth, mut reader) = fixture.start(true);
    let (header, body) = packet(&mut reader);
    assert_eq!(header, 0x3a); // QoS 1, DUP set
    assert_eq!(&body[6..8], &ids[1]);
    assert_eq!(&body[8..], &[2]);
    reader
        .write_all(&[0x40, 2, ids[1][0], ids[1][1], 0xc0, 0])
        .unwrap();
    assert_eq!(packet(&mut reader), (0xd0, vec![]));
}
