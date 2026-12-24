use super::*;

fn schedule(observer: &TcpStream, delay: u8) {
    let mut owner = TcpStream::connect(observer.peer_addr().unwrap()).unwrap();
    owner
        .set_read_timeout(Some(Duration::from_secs(4)))
        .unwrap();
    // MQTT 5, Clean Start, retained QoS 0 Will, 60-second Session Expiry.
    let mut body = b"\0\x04MQTT\x05\x26\0\0\x05\x11\0\0\0\x3c\0\x03own\x05\x18\0\0\0".to_vec();
    body.push(delay);
    body.extend_from_slice(b"\0\x04gone\0\x03yes");
    owner.write_all(&[0x10, body.len() as u8]).unwrap();
    owner.write_all(&body).unwrap();
    let (kind, ack) = packet(&mut owner);
    assert_eq!((kind, ack[1]), (0x20, 0));
    // EOF after the broker finishes the disconnect snapshot is the crash barrier.
    owner.shutdown(std::net::Shutdown::Write).unwrap();
    assert_eq!(owner.read(&mut [0]).unwrap(), 0);
}

#[test]
fn overdue_will_is_retained_before_the_first_subscription_after_restart() {
    let fixture = Fixture::new();
    let (broker, observer) = fixture.start(false);
    schedule(&observer, 1);
    drop(broker);
    std::thread::sleep(Duration::from_millis(1100));
    let (_broker, mut observer) = fixture.start(true);
    observer.write_all(b"\x82\x09\0\x01\0\x04gone\0").unwrap();
    let frames = [packet(&mut observer), packet(&mut observer)];
    assert!(frames.contains(&(0x90, vec![0, 1, 0])));
    assert!(frames.contains(&(0x31, b"\0\x04goneyes".to_vec())));
}
