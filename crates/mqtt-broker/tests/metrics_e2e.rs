//! End-to-end metrics wiring: install the global [`SnapshotRecorder`],
//! drive a real CONNECT + PUBLISH through the broker, and assert a `mqtt_*`
//! metric actually moves — proving the metrics pipeline is not a no-op when a
//! recorder is installed (the `--metrics` path).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use mqtt_broker::metrics::SnapshotRecorder;
use mqtt_broker::{BrokerConfig, accept_loop, default_shared};
use mqtt_codec::MqttCodec;
use mqtt_proto::packet::{Connect, Publish};
use mqtt_proto::properties::Properties;
use mqtt_proto::qos::QoS;
use mqtt_proto::topic::TopicName;
use mqtt_proto::{Packet, ProtocolVersion};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::{FramedRead, FramedWrite};

#[tokio::test]
async fn global_metrics_recorder_captures_a_real_publish() {
    // Install the process-global recorder (once per process). This binary is a
    // separate test process, so the install is isolated from the lib tests.
    let Some(recorder) = SnapshotRecorder::new().install_global().ok() else {
        // A global recorder is already installed in this process; the broker's
        // records still land in some recorder, so there is nothing to prove here.
        return;
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shared = default_shared(BrokerConfig {
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    })
    .unwrap();
    let broker = tokio::spawn(async move {
        let _ = accept_loop(listener, shared).await;
    });

    // Real CONNECT + PUBLISH (QoS 0) through the broker.
    let stream = TcpStream::connect(addr).await.unwrap();
    let (read_half, write_half) = stream.into_split();
    let mut write = FramedWrite::new(
        write_half,
        MqttCodec::with_default_limit(ProtocolVersion::V311),
    );
    write
        .send(Packet::Connect(Connect {
            protocol_version: ProtocolVersion::V311,
            client_id: "metrics-e2e".into(),
            clean_start: true,
            keep_alive: 60,
            username: None,
            password: None,
            will: None,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let mut read = FramedRead::new(
        read_half,
        MqttCodec::with_default_limit(ProtocolVersion::V311),
    );
    let ack = read.next().await.unwrap().unwrap();
    assert!(matches!(ack, Packet::Connack(_)), "CONNECT must be acked");
    write
        .send(Packet::Publish(Publish {
            topic: TopicName::new("sensors/metrics-e2e").unwrap(),
            packet_id: None,
            qos: QoS::AtMostOnce,
            dup: false,
            retain: false,
            payload: Bytes::from_static(b"42"),
            props: Properties::new(),
        }))
        .await
        .unwrap();

    // Let the actor route the publish so the counters are recorded.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let snapshot = recorder.snapshot();
    let received = snapshot
        .get("mqtt_publish_recv_total{qos=\"0\"}")
        .map(|m| m.counter)
        .unwrap_or(0);
    let active = snapshot
        .get("mqtt_active_connections")
        .map(|m| m.gauge)
        .unwrap_or(0.0);
    assert!(
        received > 0 || active > 0.0,
        "a real CONNECT/PUBLISH must move at least one mqtt_* metric \
         (publish_recv={received}, active_connections={active}); full snapshot: {snapshot:?}"
    );

    broker.abort();
}
