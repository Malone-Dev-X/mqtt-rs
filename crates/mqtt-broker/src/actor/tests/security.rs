use super::*;
use crate::auth::{Acl, AclDecision, Identity};
use crate::registry::{ConnCmd, ConnectionHandle};
use mqtt_proto::packet::LastWill;
use mqtt_proto::{TopicFilter, TopicName};
use mqtt_router::SubscribeEntry;

struct RevokedAcl;

impl Acl for RevokedAcl {
    fn allow_publish(&self, _: &Identity, _: &str) -> AclDecision {
        AclDecision::Deny
    }
    fn allow_subscribe(&self, _: &Identity, _: &str) -> AclDecision {
        AclDecision::Deny
    }
}

#[tokio::test]
async fn will_rechecks_acl_before_retained_write_or_delivery() {
    let shared = Arc::new(
        BrokerShared::builder(BrokerConfig::default())
            .router(Arc::new(mqtt_router::Router::new(
                RouterStrategy::RoundRobin,
            )))
            .acl(Arc::new(RevokedAcl))
            .build()
            .unwrap(),
    );
    let topic = TopicName::new("revoked/will").unwrap();
    let identity = Identity {
        principal: "alice".into(),
        client_id: "owner".into(),
        groups: Vec::new(),
    };
    let will = LastWill::new(
        topic.clone(),
        Bytes::from_static(b"denied"),
        QoS::AtLeastOnce,
    )
    .retain(true);
    let acl = shared.current_acl();
    super::super::will::publish_will(&shared, &identity, &acl, &Some(will), 0)
        .await
        .unwrap();
    assert!(shared.retained.get(&topic).unwrap().is_none());
    assert_eq!(
        shared
            .sys_messages_recv
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
}

#[test]
fn restored_subscriptions_are_checked_against_current_acl() {
    let shared = BrokerShared::builder(BrokerConfig::default())
        .router(Arc::new(mqtt_router::Router::new(
            RouterStrategy::RoundRobin,
        )))
        .acl(Arc::new(RevokedAcl))
        .build()
        .unwrap();
    let identity = Identity {
        principal: "alice".into(),
        client_id: "owner".into(),
        groups: Vec::new(),
    };
    shared
        .sessions
        .save_session(
            &StoredSession::new("owner", false)
                .principal("alice")
                .subscriptions(vec![mqtt_proto::packet::SubRequest {
                    filter: mqtt_proto::TopicFilter::new("revoked/#").unwrap(),
                    options: mqtt_proto::packet::SubscribeOptions::new(QoS::AtMostOnce),
                }]),
        )
        .unwrap();
    shared.router.subscribe(SubscribeEntry {
        client_id: "owner".into(),
        filter: TopicFilter::new("revoked/#").unwrap(),
        options: SubscribeOptions::new(QoS::AtLeastOnce),
        shared_group: None,
    });
    super::super::lifecycle::restore_subscriptions(&shared, &identity, true, &shared.acl).unwrap();
    assert!(shared.router.client_filters("owner").is_empty());
}

#[test]
fn restored_subscriptions_use_file_acl_subscribe_coverage() {
    let path = std::env::temp_dir().join(format!(
        "mqtt-acl-restore-{}-{}.json",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::write(
        &path,
        r#"{"principals":[{"principal":"alice","publish":[],"subscribe":["sensors/#"]}]}"#,
    )
    .unwrap();
    let shared = crate::default_shared(crate::BrokerConfig {
        acl_file: Some(path.to_string_lossy().into_owned()),
        allow_insecure_listener: true,
        ..crate::BrokerConfig::default()
    })
    .unwrap();
    std::fs::remove_file(&path).unwrap();
    let identity = Identity {
        principal: "alice".into(),
        client_id: "owner".into(),
        groups: Vec::new(),
    };
    shared
        .sessions
        .save_session(
            &StoredSession::new("owner", false)
                .principal("alice")
                .subscriptions(vec![
                    mqtt_proto::packet::SubRequest {
                        filter: TopicFilter::new("sensors/+").unwrap(),
                        options: SubscribeOptions::new(QoS::AtMostOnce),
                    },
                    mqtt_proto::packet::SubRequest {
                        filter: TopicFilter::new("other/#").unwrap(),
                        options: SubscribeOptions::new(QoS::AtMostOnce),
                    },
                ]),
        )
        .unwrap();
    super::super::lifecycle::restore_subscriptions(&shared, &identity, true, &shared.acl).unwrap();
    assert_eq!(shared.router.client_filters("owner"), ["sensors/+"]);
}

#[tokio::test]
async fn stale_cleanup_cannot_delete_new_instances_state() {
    let shared = default_shared(BrokerConfig::default()).unwrap();
    let (old, _) = tokio::sync::mpsc::channel::<ConnCmd>(1);
    let (new, _) = tokio::sync::mpsc::channel::<ConnCmd>(1);
    shared
        .registry
        .register("owner", ConnectionHandle::new(new, "alice".into(), true));
    shared
        .sessions
        .save_session(&StoredSession::new("owner", false).principal("alice"))
        .unwrap();
    shared.router.subscribe(SubscribeEntry {
        client_id: "owner".into(),
        filter: TopicFilter::new("new/#").unwrap(),
        options: SubscribeOptions::new(QoS::AtLeastOnce),
        shared_group: None,
    });
    super::super::lifecycle::cleanup(&shared, "owner", &old, true, 0)
        .await
        .unwrap();
    assert_eq!(shared.registry.len(), 1);
    assert!(shared.sessions.load_session("owner").unwrap().is_some());
    assert_eq!(shared.router.client_filters("owner"), ["new/#"]);
}
