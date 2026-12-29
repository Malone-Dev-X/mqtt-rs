use super::*;
use futures::{SinkExt, StreamExt};
use mqtt_proto::packet::{Disconnect, LastWill};
use mqtt_proto::{PropertyId, TopicName};
use tokio::io::DuplexStream;
use tokio_util::codec::Framed;
mod failure;
#[cfg(feature = "redb-store")]
mod restart;
pub(super) mod stream;

type Peer = Framed<DuplexStream, mqtt_codec::MqttCodec>;

fn request(clean: bool, expiry: u32, delay: Option<u32>) -> Connect {
    let mut connect = Connect::new(ProtocolVersion::V5, "will-owner").clean_start(clean);
    connect
        .props
        .insert(Property::SessionExpiryInterval(expiry))
        .unwrap();
    connect.will = delay.map(|delay| {
        let mut will = LastWill::new(
            TopicName::new("state/will").unwrap(),
            Bytes::from_static(b"gone"),
            QoS::AtMostOnce,
        )
        .retain(true);
        will.props
            .insert(Property::WillDelayInterval(delay))
            .unwrap();
        will.props
            .insert(Property::ContentType("text/plain".into()))
            .unwrap();
        will
    });
    connect
}

pub(super) async fn open(
    shared: &Arc<BrokerShared>,
    request: Connect,
) -> (Peer, tokio::task::JoinHandle<()>) {
    let (server, client) = tokio::io::duplex(4096);
    let shared = shared.clone();
    let task = tokio::spawn(async move {
        run_connection(Box::new(stream::TestStream(server)), "test".into(), shared)
            .await
            .unwrap();
    });
    let mut peer = Framed::new(
        client,
        mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
    );
    peer.send(Packet::Connect(request)).await.unwrap();
    assert!(
        matches!(peer.next().await, Some(Ok(Packet::Connack(c))) if c.reason == ReasonCode::Success)
    );
    (peer, task)
}

fn retained(shared: &BrokerShared) -> Option<RetainedMessage> {
    shared
        .retained
        .get(&TopicName::new("state/will").unwrap())
        .unwrap()
}

async fn advance(seconds: u64) {
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::task::yield_now().await;
}

/// Quiesce the dedicated redb store thread under a paused virtual clock: its blocking redb I/O
/// completes in *real* time, which `advance` (virtual clock) does not interleave with. Each
/// cycle yields (advancing the spawned Will/connection task so it submits its next thread
/// request), issues a FIFO drain barrier so the thread is guaranteed to have flushed all redb
/// work queued so far, and gives a short real-time slice for the I/O to finish. Repeat enough
/// to fully drain the current chain before asserting.
#[cfg(feature = "redb-store")]
async fn settle(shared: &BrokerShared) {
    if let Some(thread) = shared.recovery_db_thread() {
        for _ in 0..64 {
            tokio::task::yield_now().await;
            let _ = thread.drain().await;
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

/// Deterministically release the redb file held by this broker so the *same* file can be re-opened
/// (a broker restart in the test). The dedicated store thread and the will/dispatch timers only
/// free their strong refs when the last `BrokerShared` reference is dropped, but under a paused
/// virtual clock those timers hold transient strong refs and are not quiesced by `advance`.
/// Signal a graceful stop and wait for transient task references to the broker to drop before
/// the caller releases its own handle and re-opens the same redb file.
#[cfg(feature = "redb-store")]
async fn quiesce(shared: &Arc<BrokerShared>) {
    shared.request_shutdown();
    for _ in 0..500 {
        if Arc::strong_count(shared) == 1 {
            return;
        }
        tokio::task::yield_now().await;
        std::thread::sleep(Duration::from_millis(2));
    }
}

#[tokio::test]
async fn expired_delivery_in_the_channel_is_dropped_by_the_actor()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig::default())?;
    let (mut peer, task) = open(&shared, request(false, 30, None)).await;
    let handle = shared
        .registry
        .get("will-owner")
        .ok_or("connection handle is missing")?;
    let expired = crate::deliver::RoutedPublish {
        options: SubscribeOptions::new(QoS::AtMostOnce),
        msg: mqtt_proto::Message::new(
            mqtt_proto::TopicName::new("state/test")?,
            Bytes::new(),
            QoS::AtMostOnce,
        ),
        client_id: "will-owner".into(),
        sub_ids: Vec::new(),
        is_retained_delivery: false,
    };
    handle
        .try_deliver_until(expired, Some(Instant::now() - Duration::from_secs(1)))
        .unwrap();
    // The expired delivery is dropped without a PUBLISH; the loop is still alive.
    peer.send(Packet::Pingreq).await?;
    let next = peer.next().await.unwrap().unwrap();
    assert!(matches!(next, Packet::Pingresp), "{next:?}");
    drop(peer);
    task.await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn delay_comes_from_will_properties_and_is_not_forwarded() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    let (peer, task) = open(&shared, request(true, 30, Some(5))).await;
    drop(peer);
    task.await.unwrap();
    assert!(retained(&shared).is_none());
    advance(4).await;
    assert!(retained(&shared).is_none());
    advance(1).await;
    let message = retained(&shared).unwrap();
    assert!(
        message
            .properties
            .get(PropertyId::WillDelayInterval)
            .is_none()
    );
    assert_eq!(
        message.properties.get(PropertyId::ContentType),
        Some(&Property::ContentType("text/plain".into()))
    );
}

#[tokio::test(start_paused = true)]
async fn session_expiry_caps_will_delay_including_zero() {
    for expiry in [0, 2] {
        let shared = default_shared(BrokerConfig::default()).unwrap();
        let (peer, task) = open(&shared, request(true, expiry, Some(10))).await;
        drop(peer);
        task.await.unwrap();
        if expiry > 0 {
            assert!(retained(&shared).is_none());
            advance(u64::from(expiry)).await;
        }
        assert!(retained(&shared).is_some(), "expiry={expiry}");
    }
}

#[tokio::test(start_paused = true)]
async fn session_resume_and_takeover_cancel_previous_delayed_will() {
    for takeover in [false, true] {
        let shared = default_shared(BrokerConfig::default()).unwrap();
        let (peer, task) = open(&shared, request(true, 30, Some(5))).await;
        if !takeover {
            drop(peer);
            task.await.unwrap();
        }
        let (_peer, _task) = open(&shared, request(false, 30, None)).await;
        advance(6).await;
        assert!(retained(&shared).is_none(), "takeover={takeover}");
    }
}

#[tokio::test(start_paused = true)]
async fn clean_start_ends_previous_session_and_publishes_pending_will() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    let (peer, task) = open(&shared, request(true, 300, Some(30))).await;
    drop(peer);
    task.await.unwrap();
    assert!(retained(&shared).is_none());
    let (_peer, _task) = open(&shared, request(true, 30, None)).await;
    assert!(retained(&shared).is_some());
}

#[tokio::test(start_paused = true)]
async fn disconnect_with_will_preserves_delay() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    let (mut peer, task) = open(&shared, request(true, 30, Some(5))).await;
    peer.send(Packet::Disconnect(Disconnect {
        reason: ReasonCode::DisconnectWithWill,
        props: Properties::new(),
    }))
    .await
    .unwrap();
    task.await.unwrap();
    assert!(retained(&shared).is_none());
    advance(5).await;
    assert!(retained(&shared).is_some());
}
