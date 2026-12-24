use super::*;
use futures::{SinkExt, StreamExt};
use mqtt_proto::packet::{SubRequest, Subscribe};

#[tokio::test]
async fn silent_connection_expires_without_any_post_connect_packet()
-> Result<(), Box<dyn std::error::Error>> {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    let (_peer, task) = super::will_lifecycle::open(
        &shared,
        Connect::new(ProtocolVersion::V5, "silent").keep_alive(1),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(3), task).await??;
    Ok(())
}

#[tokio::test]
async fn subscription_traffic_refreshes_the_server_keep_alive_clock() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    let (mut peer, task) = super::will_lifecycle::open(
        &shared,
        Connect::new(ProtocolVersion::V5, "busy-subscriber").keep_alive(1),
    )
    .await;
    peer.send(Packet::Pingreq).await.unwrap();
    assert!(matches!(peer.next().await, Some(Ok(Packet::Pingresp))));
    for id in 1..=4 {
        tokio::time::sleep(Duration::from_millis(700)).await;
        peer.send(Packet::Subscribe(Subscribe {
            packet_id: mqtt_proto::PacketId(id),
            requests: vec![SubRequest {
                filter: mqtt_proto::TopicFilter::new("heartbeat/#").unwrap(),
                options: SubscribeOptions::new(QoS::AtMostOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
        assert!(matches!(peer.next().await, Some(Ok(Packet::Suback(_)))));
    }
    drop(peer);
    task.await.unwrap();
}

/// With the redb backend, the connection actor's heartbeat (PINGRESP) stays bounded
/// while a burst of redb store writes is in flight through the off-thread boundary. The writes
/// run on tokio's blocking pool, so the async worker that services PINGRESP is never starved.
#[cfg(feature = "redb-store")]
#[tokio::test]
async fn actor_heartbeat_stays_bounded_during_concurrent_redb_writes()
-> Result<(), Box<dyn std::error::Error>> {
    use crate::{StoreBackend, shared_with_backend};

    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let path = std::env::temp_dir().join(format!("mqtt-hb-{}-{unique}.redb", std::process::id()));
    let config = BrokerConfig {
        store_backend: StoreBackend::Redb(path.clone()),
        ..BrokerConfig::default()
    };
    let shared = shared_with_backend(config)?;
    let (mut peer, task) = super::will_lifecycle::open(
        &shared,
        Connect::new(ProtocolVersion::V5, "hb").keep_alive(1),
    )
    .await;

    // Concurrent redb write load, dispatched through the off-thread boundary (blocking pool).
    let loader = tokio::spawn(async move {
        let off = shared.off.clone();
        for i in 0..1000u32 {
            let session = StoredSession::new(format!("load-{i}"), false);
            let off = off.clone();
            let store = Arc::clone(&shared);
            off.run(move || store.sessions.save_session(&session))
                .await?;
        }
        Ok::<(), crate::error::BrokerError>(())
    });

    // While the load is in flight, the actor's heartbeat must stay responsive.
    let start = Instant::now();
    peer.send(Packet::Pingreq).await?;
    assert!(matches!(peer.next().await, Some(Ok(Packet::Pingresp))));
    let ping = start.elapsed();
    loader.await.unwrap().unwrap();
    drop(peer);
    task.await.unwrap();
    let _ = std::fs::remove_file(&path);
    assert!(
        ping < Duration::from_secs(5),
        "PINGRESP took {ping:?} while 1000 concurrent redb writes were in flight"
    );
    Ok(())
}

/// C3 (cold paths): the connection actor's heartbeat (PINGRESP) stays bounded while the
/// cold-path off-thread boundary (session save/delete + expiry sweep) does concurrent redb
/// work. That blocking store I/O runs on tokio's blocking pool, so the async worker that
/// services PINGRESP is never starved.
#[cfg(feature = "redb-store")]
#[tokio::test]
async fn actor_heartbeat_stays_bounded_during_concurrent_coldpath_redb_work()
-> Result<(), Box<dyn std::error::Error>> {
    use crate::{StoreBackend, shared_with_backend};

    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let path =
        std::env::temp_dir().join(format!("mqtt-cold-hb-{}-{unique}.redb", std::process::id()));
    let config = BrokerConfig {
        store_backend: StoreBackend::Redb(path.clone()),
        ..BrokerConfig::default()
    };
    let shared = shared_with_backend(config)?;
    let (mut peer, task) = super::will_lifecycle::open(
        &shared,
        Connect::new(ProtocolVersion::V5, "cold-hb").keep_alive(1),
    )
    .await;

    // Concurrent cold-path redb work through the off-thread boundary: session save/delete
    // cycles plus periodic expiry sweeps, all dispatched off the async worker.
    let shared2 = Arc::clone(&shared);
    let loader = tokio::spawn(async move {
        for i in 0..1500u32 {
            let session = StoredSession::new(format!("coldload-{i}"), false);
            let cid = session.client_id.clone();
            shared2
                .sessions_off_thread(move |s| s.save_session(&session))
                .await?;
            shared2
                .sessions_off_thread(move |s| s.delete_session(&cid))
                .await?;
            if i % 250 == 0 {
                crate::actor::sweep_once(&shared2, Instant::now()).await?;
            }
        }
        Ok::<(), crate::error::BrokerError>(())
    });

    // While the cold-path load is in flight, the actor's heartbeat must stay responsive.
    let start = Instant::now();
    peer.send(Packet::Pingreq).await?;
    assert!(matches!(peer.next().await, Some(Ok(Packet::Pingresp))));
    let ping = start.elapsed();
    loader.await.unwrap().unwrap();
    drop(peer);
    task.await.unwrap();
    let _ = std::fs::remove_file(&path);
    assert!(
        ping < Duration::from_secs(5),
        "PINGRESP took {ping:?} while cold-path redb session save/delete + expiry sweeps were in flight"
    );
    Ok(())
}
