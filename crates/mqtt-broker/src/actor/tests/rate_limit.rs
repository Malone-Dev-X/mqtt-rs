//! E2E ingress PUBLISH rate limiting: a bounded burst passes the gate, and the
//! over-budget tail is dropped at the ingress (not delivered to subscribers).

use super::*;
use futures::{SinkExt, StreamExt};
use mqtt_proto::packet::{SubRequest, Subscribe};
use mqtt_proto::{PacketId, TopicFilter, TopicName};
use tokio::io::DuplexStream;
use tokio_util::codec::Framed;

type Peer = Framed<DuplexStream, mqtt_codec::MqttCodec>;

/// Open a peer subscribed to the test topic; returns it so the caller can drain deliveries.
async fn subscriber(
    shared: &Arc<BrokerShared>,
    id: &str,
) -> Result<Peer, Box<dyn std::error::Error>> {
    let (mut peer, _task) =
        super::will_lifecycle::open(shared, Connect::new(ProtocolVersion::V5, id)).await;
    peer.send(Packet::Subscribe(Subscribe {
        packet_id: PacketId(1),
        requests: vec![SubRequest {
            filter: TopicFilter::new("rl/#")?,
            options: SubscribeOptions::new(QoS::AtLeastOnce),
        }],
        props: Properties::new(),
    }))
    .await?;
    assert!(matches!(peer.next().await, Some(Ok(Packet::Suback(_)))));
    Ok(peer)
}

/// Publish `n` QoS0 messages from a fresh publisher connection (its peer drops on return).
async fn burst_pub(
    shared: &Arc<BrokerShared>,
    id: &str,
    n: u32,
) -> Result<(), Box<dyn std::error::Error>> {
    let (mut peer, _task) =
        super::will_lifecycle::open(shared, Connect::new(ProtocolVersion::V5, id)).await;
    for _ in 0..n {
        peer.send(Packet::Publish(Publish::new(
            TopicName::new("rl/topic")?,
            Bytes::from_static(b"x"),
            QoS::AtMostOnce,
        )))
        .await?;
    }
    Ok(())
}

/// Drain `n` PUBLISH from `subscriber` (a bounded wait makes a missing delivery fail fast).
async fn drain(subscriber: &mut Peer, n: u32) -> Result<u32, Box<dyn std::error::Error>> {
    let mut got = 0;
    while got < n {
        let item = tokio::time::timeout(Duration::from_secs(2), subscriber.next())
            .await
            .map_err(|_| "timed out waiting for a delivered PUBLISH")?;
        let packet = item.ok_or("subscriber stream ended before the burst was delivered")?;
        assert!(matches!(packet, Ok(Packet::Publish(_))));
        got += 1;
    }
    Ok(got)
}

/// A second read times out: the over-budget PUBLISH were dropped, not delayed.
async fn no_further(subscriber: &mut Peer) {
    assert!(
        tokio::time::timeout(Duration::from_millis(300), subscriber.next())
            .await
            .is_err(),
        "expected no further delivery: the over-budget PUBLISH were dropped at the ingress gate"
    );
}

/// R2: per-connection limit (rate 3) — 5 rapid PUBLISH → exactly 3 delivered, 2 dropped.
#[tokio::test]
async fn per_conn_ingress_limit_drops_over_budget_publish() -> Result<(), Box<dyn std::error::Error>>
{
    let shared = default_shared(BrokerConfig {
        publish_rate_limit_per_conn: Some(3),
        ..BrokerConfig::default()
    })?;
    let mut subscriber = subscriber(&shared, "rl-sub").await?;
    burst_pub(&shared, "rl-pub", 5).await?;
    assert_eq!(drain(&mut subscriber, 3).await?, 3);
    no_further(&mut subscriber).await;
    Ok(())
}

/// R3: global limit (rate 4) shared by two publishers — 6 total → 4 delivered, 2 dropped.
#[tokio::test]
async fn global_ingress_limit_drops_over_budget_publish() -> Result<(), Box<dyn std::error::Error>>
{
    let shared = default_shared(BrokerConfig {
        publish_rate_limit_global: Some(4),
        ..BrokerConfig::default()
    })?;
    let mut subscriber = subscriber(&shared, "rl-sub").await?;
    burst_pub(&shared, "rl-p1", 3).await?;
    burst_pub(&shared, "rl-p2", 3).await?;
    assert_eq!(drain(&mut subscriber, 4).await?, 4);
    no_further(&mut subscriber).await;
    Ok(())
}

#[tokio::test]
async fn zero_global_limit_leaves_ingress_unthrottled() -> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig {
        publish_rate_limit_global: Some(0),
        ..BrokerConfig::default()
    })?;
    let mut subscriber = subscriber(&shared, "rl-sub").await?;
    burst_pub(&shared, "rl-pub", 20).await?;
    assert_eq!(drain(&mut subscriber, 20).await?, 20);
    Ok(())
}
