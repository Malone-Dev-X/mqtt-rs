//! MQTT 5 interoperability with Mosquitto's test-only `mirror` plugin.

use bytes::Bytes;
use mqtt_client::{AuthSession, Client, ClientConfig, ClientError, ClientEvent, EnhancedAuth};
use mqtt_proto::{ProtocolVersion, QoS};
use std::error::Error;
use std::time::Duration;

#[derive(Default)]
struct Mirror {
    challenged: bool,
}

impl AuthSession for Mirror {
    fn initial_data(&mut self) -> Result<Bytes, ClientError> {
        Ok(Bytes::from_static(b"a\0\xff"))
    }

    fn respond(&mut self, challenge: &[u8]) -> Result<Bytes, ClientError> {
        if self.challenged || challenge != b"\xff\0a" {
            return Err(ClientError::ProtocolViolation);
        }
        self.challenged = true;
        // Fixed test vector from auth_plugin_extended_multiple.c.
        Ok(Bytes::from_static(b"supercalifragilisticexpialidocious"))
    }

    fn finish(&mut self, data: &[u8]) -> Result<(), ClientError> {
        if !self.challenged || !data.is_empty() {
            return Err(ClientError::ProtocolViolation);
        }
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let port: u16 = std::env::args().nth(1).ok_or("missing port")?.parse()?;
    tokio::time::timeout(Duration::from_secs(10), verify(port)).await?
}

async fn verify(port: u16) -> Result<(), Box<dyn Error>> {
    let config = ClientConfig::new(format!("mqtt://127.0.0.1:{port}"), "mirror-test")
        .protocol_version(ProtocolVersion::V5)
        .enhanced_auth(EnhancedAuth::new("mirror", || Box::new(Mirror::default())));
    let (client, mut events) = Client::connect(config).await?;
    assert!(matches!(events.recv().await, Some(ClientEvent::Connected)));
    let topic = "interop/auth";
    client.subscribe(topic, QoS::AtLeastOnce).await?;
    client
        .publish(topic, "verified", QoS::AtLeastOnce, false)
        .await?;
    let (mut ack, mut delivered) = (false, false);
    while !ack || !delivered {
        match events.recv().await {
            Some(ClientEvent::Published {
                packet_id: Some(_), ..
            }) if !ack => ack = true,
            Some(ClientEvent::Message(msg)) if !delivered => {
                assert_eq!(msg.topic.as_str(), topic);
                assert_eq!(msg.payload.as_ref(), b"verified");
                assert_eq!(msg.qos, QoS::AtLeastOnce);
                delivered = true;
            }
            event => return Err(format!("unexpected auth test event {event:?}").into()),
        }
    }
    client.disconnect().await;
    println!("PASS Mosquitto mirror AUTH, CONNACK, QoS 1 delivery and PUBACK");
    Ok(())
}
