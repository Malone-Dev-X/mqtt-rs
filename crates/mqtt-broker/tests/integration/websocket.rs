use super::*;
use mqtt_client::{Client, ClientConfig, ClientEvent};
use mqtt_transport::{ListenerConfig, MqttUri, TransportConfig};
use tokio::time::timeout;

#[tokio::test]
async fn ws_and_wss_clients_complete_publish_subscribe_and_unsubscribe_in_every_version() {
    for scheme in ["ws", "wss"] {
        let server_tls = ListenerConfig {
            cert_pem: Some(include_bytes!("../../../mqtt-py/tests/certs/server.crt").to_vec()),
            key_pem: Some(include_bytes!("../../../mqtt-py/tests/certs/server.key").to_vec()),
            ..ListenerConfig::default()
        };
        let uri = MqttUri::parse(&format!("{scheme}://127.0.0.1:0/mqtt")).unwrap();
        let listener = mqtt_transport::listen(&uri, &server_tls).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shared = default_shared(BrokerConfig {
            allow_insecure_listener: true,
            ..BrokerConfig::default()
        })
        .unwrap();
        let broker = tokio::spawn(mqtt_broker::accept_loop_tls(listener, shared.clone()));
        for version in [
            ProtocolVersion::V31,
            ProtocolVersion::V311,
            ProtocolVersion::V5,
        ] {
            let mut config = ClientConfig::new(format!("{scheme}://{addr}/mqtt"), "ws-client")
                .protocol_version(version);
            config.transport_config = TransportConfig {
                ca_pem: Some(include_bytes!("../../../mqtt-py/tests/certs/ca.crt").to_vec()),
                ..TransportConfig::default()
            };
            let (client, mut events) = Client::connect(config).await.unwrap();
            assert!(matches!(
                timeout(Duration::from_secs(3), events.recv())
                    .await
                    .unwrap(),
                Some(ClientEvent::Connected)
            ));
            client
                .subscribe("websocket/#", QoS::ExactlyOnce)
                .await
                .unwrap();
            for qos in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce] {
                client
                    .publish("websocket/test", b"binary\x00payload", qos, false)
                    .await
                    .unwrap();
                let mut delivered = false;
                let mut published = false;
                while !delivered || !published {
                    match timeout(Duration::from_secs(3), events.recv())
                        .await
                        .unwrap()
                        .unwrap()
                    {
                        ClientEvent::Message(message) => {
                            assert_eq!(message.topic.as_str(), "websocket/test");
                            assert_eq!(message.payload.as_ref(), b"binary\x00payload");
                            assert_eq!(message.qos, qos);
                            delivered = true;
                        }
                        ClientEvent::Published { .. } => published = true,
                        event => panic!("unexpected {scheme}/{version:?} event: {event:?}"),
                    }
                }
            }
            client.unsubscribe("websocket/#").await.unwrap();
            client
                .publish(
                    "websocket/test",
                    b"after unsubscribe",
                    QoS::AtLeastOnce,
                    false,
                )
                .await
                .unwrap();
            assert!(matches!(
                timeout(Duration::from_secs(3), events.recv())
                    .await
                    .unwrap(),
                Some(ClientEvent::Published { .. })
            ));
            assert!(
                timeout(Duration::from_millis(50), events.recv())
                    .await
                    .is_err()
            );
            client.disconnect().await;
        }
        shared.request_shutdown();
        timeout(Duration::from_secs(3), broker)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
