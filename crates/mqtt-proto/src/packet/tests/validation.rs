use super::*;

#[test]
fn connect_validate_client_id_paths() {
    // v3 clean_start=1 with an empty ID: allowed (sessionPresent=0).
    let ok_v3_empty = Connect {
        protocol_version: crate::ProtocolVersion::V311,
        client_id: String::new(),
        clean_start: true,
        keep_alive: 30,
        username: None,
        password: None,
        will: None,
        props: Properties::new(),
    };
    assert!(ok_v3_empty.validate_client_id().is_ok());
    // v3 clean_start=0 with an empty ID: rejected.
    let bad_v3_empty = Connect {
        protocol_version: crate::ProtocolVersion::V311,
        client_id: String::new(),
        clean_start: false,
        keep_alive: 30,
        username: None,
        password: None,
        will: None,
        props: Properties::new(),
    };
    assert!(matches!(
        bad_v3_empty.validate_client_id(),
        Err(ProtoError::ClientIdNotValid)
    ));
    // MQTT 3.1 has no server-assigned zero-byte ID path: reject regardless of Clean Session.
    for clean_start in [false, true] {
        let empty_v31 = Connect {
            protocol_version: crate::ProtocolVersion::V31,
            client_id: String::new(),
            clean_start,
            ..bad_v3_empty.clone()
        };
        assert!(
            matches!(
                empty_v31.validate_client_id(),
                Err(ProtoError::ClientIdNotValid)
            ),
            "clean_start={clean_start}"
        );
    }
    // Empty v5 ID: allowed (server supplies Assigned Client Identifier).
    let ok_v5_empty = Connect {
        protocol_version: crate::ProtocolVersion::V5,
        client_id: String::new(),
        clean_start: true,
        keep_alive: 30,
        username: None,
        password: None,
        will: None,
        props: Properties::new(),
    };
    assert!(ok_v5_empty.validate_client_id().is_ok());
    // Nonempty ID containing U+0000: rejected.
    let bad_id = Connect {
        client_id: "a\u{0000}b".into(),
        ..ok_v5_empty
    };
    assert!(bad_id.validate_client_id().is_err());
}

#[test]
fn packet_id_try_from() {
    assert!(PacketId::try_from(1u16).is_ok());
    assert!(PacketId::try_from(0u16).is_err());
    assert_eq!(PacketId::try_from(65535u16).unwrap().get(), 65535);
}

#[test]
fn publish_payload_bytes_zero_copy() {
    let mut p = Publish {
        topic: empty_topic(),
        packet_id: None,
        qos: QoS::AtMostOnce,
        dup: false,
        retain: false,
        payload: bytes::Bytes::from_static(b"payload-bytes"),
        props: Properties::new(),
    };
    assert_eq!(p.payload_bytes(), b"payload-bytes");
    // Empty payload.
    p.payload = bytes::Bytes::new();
    assert_eq!(p.payload_bytes().len(), 0);
}
