//! Live request/reply peer for `examples/interop_live.py`.

use mqtt_client::{Client, ClientConfig, ClientEvent};
use mqtt_proto::{Properties, Property, ProtocolVersion, QoS, UserProperty};
use std::error::Error;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let uri = args.next().ok_or("missing URI")?;
    let version = match args.next().as_deref() {
        Some("3.1") => ProtocolVersion::V31,
        Some("3.1.1") => ProtocolVersion::V311,
        Some("5.0") => ProtocolVersion::V5,
        _ => return Err("expected 3.1, 3.1.1 or 5.0".into()),
    };
    let mut config = ClientConfig::new(uri, "rust-live").protocol_version(version);
    if let Some(ca) = args.next() {
        config.transport_config.ca_pem = Some(std::fs::read(ca)?);
    }
    tokio::time::timeout(Duration::from_secs(15), async {
        let (client, mut events) = Client::connect(config).await?;
        if !matches!(events.recv().await, Some(ClientEvent::Connected)) {
            return Err("initial connection failed".into());
        }
        client.subscribe("live/reply", QoS::ExactlyOnce).await?;
        let mut props = Properties::new();
        if version == ProtocolVersion::V5 {
            props.insert(Property::ContentType("application/octet-stream".into()))?;
            props.insert(Property::CorrelationData(bytes::Bytes::from_static(
                b"\0\xff",
            )))?;
            for value in ["北", "南"] {
                props.insert(Property::UserProp(UserProperty::new("zone", value)?))?;
            }
        }
        for qos in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce] {
            let payload = [qos.bits(), 0, 255];
            client
                .publish_properties("live/request", payload, qos, false, props.clone())
                .await?;
            // The peer can reply before the broker acknowledges our publication.
            let (mut published, mut received) = (false, false);
            while !published || !received {
                match events.recv().await {
                    Some(ClientEvent::Published { message, .. })
                        if !published && message.qos == qos =>
                    {
                        published = true
                    }
                    Some(ClientEvent::Message(msg)) if !received => {
                        assert_eq!(msg.topic.as_str(), "live/reply");
                        assert_eq!(msg.payload.as_ref(), &[255, 0, qos.bits()]);
                        assert_eq!(msg.qos, qos);
                        assert!(!msg.retain);
                        for property in props.iter() {
                            assert!(msg.properties.iter().any(|item| item == property));
                        }
                        received = true;
                    }
                    event => return Err(format!("unexpected event {event:?}").into()),
                }
            }
        }
        client.disconnect().await;
        Ok::<_, Box<dyn Error>>(())
    })
    .await?
}
