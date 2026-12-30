use super::*;
use crate::auth::{Acl, AclDecision, Identity};
use futures::{SinkExt, StreamExt};
use mqtt_proto::packet::{SubRequest, Subscribe, Unsuback, Unsubscribe};
use mqtt_proto::{PacketId, TopicFilter};

type TestResult = Result<(), Box<dyn std::error::Error>>;

struct DenySubscribeAcl;

impl Acl for DenySubscribeAcl {
    fn allow_publish(&self, _: &Identity, _: &str) -> AclDecision {
        AclDecision::Allow
    }

    fn allow_subscribe(&self, _: &Identity, _: &str) -> AclDecision {
        AclDecision::Deny
    }
}

fn request(id: u16, filters: &[&str]) -> Result<Unsubscribe, Box<dyn std::error::Error>> {
    Ok(Unsubscribe {
        packet_id: PacketId(id),
        filters: filters
            .iter()
            .map(TopicFilter::new)
            .collect::<Result<_, _>>()?,
        props: Properties::new(),
    })
}

#[tokio::test]
async fn unsubscribe_repairs_snapshot_filtered_by_acl_restore() -> TestResult {
    let shared = Arc::new(
        BrokerShared::builder(BrokerConfig::default())
            .router(Arc::new(mqtt_router::Router::new(
                RouterStrategy::RoundRobin,
            )))
            .acl(Arc::new(DenySubscribeAcl))
            .build()?,
    );
    shared.sessions.save_session(
        &StoredSession::new("acl-unsubscriber", false)
            .principal("anonymous")
            .subscriptions(vec![SubRequest {
                filter: TopicFilter::new("revoked/#")?,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }]),
    )?;
    let mut connect = Connect::new(ProtocolVersion::V5, "acl-unsubscriber").clean_start(false);
    connect.props.insert(Property::SessionExpiryInterval(60))?;
    let (mut peer, task) = super::will_lifecycle::open(&shared, connect).await;
    assert!(shared.router.client_filters("acl-unsubscriber").is_empty());

    peer.send(Packet::Unsubscribe(request(1, &["revoked/#"])?))
        .await?;
    let Some(Ok(Packet::Unsuback(Unsuback { entries, .. }))) = peer.next().await else {
        return Err("missing UNSUBACK".into());
    };
    assert_eq!(
        entries.iter().map(|entry| entry.reason).collect::<Vec<_>>(),
        vec![ReasonCode::NoSubscriptionExisted]
    );
    assert!(
        shared
            .sessions
            .load_session("acl-unsubscriber")?
            .ok_or("missing stored session")?
            .subscriptions
            .is_empty()
    );
    drop(peer);
    task.await?;
    Ok(())
}

#[tokio::test]
async fn unsubscribe_reports_removed_and_missing_filters_per_entry() -> TestResult {
    let shared = default_shared(BrokerConfig::default())?;
    let mut connect = Connect::new(ProtocolVersion::V5, "unsubscriber").clean_start(false);
    connect.props.insert(Property::SessionExpiryInterval(60))?;
    let (mut peer, task) = super::will_lifecycle::open(&shared, connect).await;
    peer.send(Packet::Subscribe(Subscribe {
        packet_id: PacketId(1),
        requests: vec![
            SubRequest {
                filter: TopicFilter::new("unsub/keep/#")?,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            },
            SubRequest {
                filter: TopicFilter::new("unsub/drop/#")?,
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            },
        ],
        props: Properties::new(),
    }))
    .await?;
    assert!(matches!(peer.next().await, Some(Ok(Packet::Suback(_)))));

    peer.send(Packet::Unsubscribe(request(
        2,
        &["unsub/drop/#", "unsub/missing"],
    )?))
    .await?;
    let Some(Ok(Packet::Unsuback(Unsuback { entries, .. }))) = peer.next().await else {
        return Err("missing UNSUBACK".into());
    };
    assert_eq!(
        entries.iter().map(|entry| entry.reason).collect::<Vec<_>>(),
        vec![ReasonCode::Success, ReasonCode::NoSubscriptionExisted]
    );
    assert_eq!(
        shared.router.client_filters("unsubscriber"),
        ["unsub/keep/#"]
    );
    let stored = shared
        .sessions
        .load_session("unsubscriber")?
        .ok_or("missing stored session")?;
    assert_eq!(
        stored
            .subscriptions
            .iter()
            .map(|request| request.filter.as_str())
            .collect::<Vec<_>>(),
        ["unsub/keep/#"]
    );

    peer.send(Packet::Unsubscribe(request(
        3,
        &["unsub/keep/#", "unsub/keep/#"],
    )?))
    .await?;
    let Some(Ok(Packet::Unsuback(Unsuback { entries, .. }))) = peer.next().await else {
        return Err("missing UNSUBACK".into());
    };
    assert_eq!(
        entries.iter().map(|entry| entry.reason).collect::<Vec<_>>(),
        vec![ReasonCode::Success, ReasonCode::NoSubscriptionExisted]
    );
    let stored = shared
        .sessions
        .load_session("unsubscriber")?
        .ok_or("missing stored session")?;
    assert!(stored.subscriptions.is_empty());
    drop(peer);
    task.await?;
    Ok(())
}
