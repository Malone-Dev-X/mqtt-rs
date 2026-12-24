use crate::connection_options::ConnectionOptions;
use mqtt_client::ClientConfig;
use mqtt_proto::{ProtocolVersion, qos::QoS, topic::TopicName};
use std::time::Duration;

#[test]
fn absent_options_use_engine_defaults_without_overriding_keep_alive() {
    let options = ConnectionOptions::default();
    let mut config = ClientConfig::new("mqtt://localhost", "defaults").keep_alive(17);
    options.apply_to(&mut config);
    assert_eq!(config.keep_alive, 17);
    assert_eq!(config.protocol_version, ProtocolVersion::V311);
    assert_eq!(config.receive_maximum, mqtt_proto::DEFAULT_RECEIVE_MAXIMUM);
    assert_eq!(config.max_packet_size, mqtt_proto::DEFAULT_MAX_PACKET_SIZE);
    assert_eq!(config.session_expiry_interval, None);
    assert_eq!(config.topic_alias_max, None);
    assert_eq!(config.reconnect_initial, Duration::from_millis(500));
    assert_eq!(config.reconnect_max, Duration::from_secs(30));
    assert!(config.username.is_none() && config.password.is_none() && config.will.is_none());
}

#[test]
fn explicit_options_reach_the_engine_without_changing_connection_identity()
-> Result<(), Box<dyn std::error::Error>> {
    let options = ConnectionOptions {
        protocol_version: ProtocolVersion::V5,
        session_expiry_interval: Some(3600),
        receive_maximum: Some(12),
        max_packet_size: Some(2048),
        topic_alias_max: Some(3),
        username: Some("alice".into()),
        password: Some("secret".into()),
        will: Some(mqtt_proto::packet::LastWill {
            topic: TopicName::new("options/will")?,
            payload: b"bye".as_slice().into(),
            qos: QoS::AtLeastOnce,
            retain: true,
            props: mqtt_proto::Properties::new(),
        }),
        reconnect_initial: Some(10),
        reconnect_max: Some(100),
        transport_config: Some(mqtt_transport::TransportConfig {
            ca_pem: Some(b"ca".to_vec()),
            client_cert_pem: Some(b"cert".to_vec()),
            client_key_pem: Some(b"key".to_vec()),
        }),
        ..ConnectionOptions::default()
    };
    let mut config = ClientConfig::new("mqtts://localhost", "explicit").keep_alive(23);
    options.apply_to(&mut config);
    assert_eq!(config.uri, "mqtts://localhost");
    assert_eq!(config.client_id, "explicit");
    assert_eq!(config.keep_alive, 23);
    assert_eq!(config.protocol_version, ProtocolVersion::V5);
    assert_eq!(config.session_expiry_interval, Some(3600));
    assert_eq!(config.receive_maximum, 12);
    assert_eq!(config.max_packet_size, 2048);
    assert_eq!(config.topic_alias_max, Some(3));
    assert_eq!(config.username.as_deref(), Some("alice"));
    assert_eq!(config.password.as_deref(), Some("secret"));
    let will = config.will.ok_or("configured Will missing")?;
    assert_eq!(will.topic.as_str(), "options/will");
    assert_eq!(will.payload.as_ref(), b"bye");
    assert_eq!(will.qos, QoS::AtLeastOnce);
    assert!(will.retain);
    assert_eq!(config.reconnect_initial, Duration::from_millis(10));
    assert_eq!(config.reconnect_max, Duration::from_millis(100));
    assert_eq!(
        config.transport_config.ca_pem.as_deref(),
        Some(b"ca".as_slice())
    );
    assert_eq!(
        config.transport_config.client_cert_pem.as_deref(),
        Some(b"cert".as_slice())
    );
    assert_eq!(
        config.transport_config.client_key_pem.as_deref(),
        Some(b"key".as_slice())
    );
    Ok(())
}
