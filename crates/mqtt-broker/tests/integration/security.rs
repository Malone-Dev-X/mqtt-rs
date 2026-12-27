use super::*;
use mqtt_broker::auth::{Acl, AllowAllAuth, DenyAllAcl};
use mqtt_proto::packet::Disconnect;

type Reader = FramedRead<tokio::net::tcp::OwnedReadHalf, MqttCodec>;
type Writer = FramedWrite<tokio::net::tcp::OwnedWriteHalf, MqttCodec>;

async fn open(addr: &str, connect: Connect) -> (Reader, Writer, Connack) {
    let (rd, wr) = TcpStream::connect(addr).await.unwrap().into_split();
    let mut write = FramedWrite::new(wr, MqttCodec::with_default_limit(ProtocolVersion::V5));
    write.send(Packet::Connect(connect)).await.unwrap();
    let mut read = FramedRead::new(rd, MqttCodec::with_default_limit(ProtocolVersion::V5));
    let Packet::Connack(ack) = receive(&mut read).await else {
        panic!("expected CONNACK");
    };
    (read, write, ack)
}

async fn receive(read: &mut Reader) -> Packet {
    tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

fn connect(client_id: &str, principal: &str, clean_start: bool) -> Connect {
    let mut props = Properties::new();
    props.insert(Property::SessionExpiryInterval(3600)).unwrap();
    Connect {
        protocol_version: ProtocolVersion::V5,
        client_id: client_id.into(),
        clean_start,
        keep_alive: 60,
        username: Some(principal.into()),
        password: None,
        will: None,
        props,
    }
}

fn will() -> LastWill {
    LastWill {
        topic: TopicName::new("private/will").unwrap(),
        payload: Bytes::from_static(b"forbidden"),
        qos: QoS::AtLeastOnce,
        retain: true,
        props: Properties::new(),
    }
}

#[tokio::test]
async fn denied_will_rejects_connect_before_session_creation() {
    let addr = spawn_broker_with_auth_acls(
        BrokerConfig::default(),
        Arc::new(AllowAllAuth),
        Arc::new(DenyAllAcl),
    )
    .await;
    let mut request = connect("denied-will", "alice", true);
    request.will = Some(will());
    let (_, _, ack) = open(&addr, request).await;
    assert_eq!(ack.reason, ReasonCode::NotAuthorized);
}

struct AssignedIdAcl;

impl Acl for AssignedIdAcl {
    fn allow_publish(&self, identity: &Identity, _: &str) -> AclDecision {
        if identity.client_id.is_empty() {
            AclDecision::Deny
        } else {
            AclDecision::Allow
        }
    }

    fn allow_subscribe(&self, identity: &Identity, topic: &str) -> AclDecision {
        self.allow_publish(identity, topic)
    }
}

#[tokio::test]
async fn will_acl_uses_assigned_client_id() {
    let addr = spawn_broker_with_auth_acls(
        BrokerConfig::default(),
        Arc::new(AllowAllAuth),
        Arc::new(AssignedIdAcl),
    )
    .await;
    let mut request = connect("", "alice", true);
    request.will = Some(will());
    let (mut read, mut write, ack) = open(&addr, request).await;
    assert_eq!(ack.reason, ReasonCode::Success);
    assert!(
        ack.props
            .get(PropertyId::AssignedClientIdentifier)
            .is_some()
    );
    write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("assigned/#").unwrap(),
                options: SubscribeOptions::new(QoS::AtMostOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    assert!(matches!(receive(&mut read).await, Packet::Suback(ack)
        if ack.entries[0].reason == ReasonCode::Success));
}

#[tokio::test]
async fn another_principal_cannot_take_over_active_session_even_with_clean_start() {
    let addr = spawn_broker().await;
    let (mut alice, mut writer, ack) = open(&addr, connect("owned", "alice", true)).await;
    assert_eq!(ack.reason, ReasonCode::Success);
    for clean_start in [false, true] {
        let (_, _, ack) = open(&addr, connect("owned", "bob", clean_start)).await;
        assert_eq!(ack.reason, ReasonCode::NotAuthorized);
        writer.send(Packet::Pingreq).await.unwrap();
        assert!(matches!(receive(&mut alice).await, Packet::Pingresp));
    }
}

#[tokio::test]
async fn another_principal_cannot_discard_or_restore_stored_session() {
    let addr = spawn_broker().await;
    let (mut read, mut write, _) = open(&addr, connect("stored", "alice", true)).await;
    write
        .send(Packet::Disconnect(Disconnect {
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), read.next())
            .await
            .unwrap()
            .is_none()
    );
    for clean_start in [false, true] {
        let (_, _, ack) = open(&addr, connect("stored", "bob", clean_start)).await;
        assert_eq!(ack.reason, ReasonCode::NotAuthorized);
    }
    let (_, _, ack) = open(&addr, connect("stored", "alice", false)).await;
    assert_eq!(ack.reason, ReasonCode::Success);
    assert!(ack.session_present);
}

#[tokio::test]
async fn takeover_keeps_new_connection_routable_after_old_connection_finishes() {
    let addr = spawn_broker().await;
    let (mut old, mut old_writer, _) = open(&addr, connect("takeover", "alice", true)).await;
    old_writer
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("takeover/topic").unwrap(),
                options: SubscribeOptions::new(QoS::AtMostOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    assert!(matches!(receive(&mut old).await, Packet::Suback(_)));

    let (mut current, mut writer, ack) = open(&addr, connect("takeover", "alice", false)).await;
    assert!(ack.session_present);
    let end = tokio::time::timeout(Duration::from_secs(2), old.next())
        .await
        .unwrap();
    assert!(end.is_none() || matches!(end, Some(Ok(Packet::Disconnect(_)))));
    writer
        .send(Packet::Publish(Publish::new(
            TopicName::new("takeover/topic").unwrap(),
            Bytes::from_static(b"current connection"),
            QoS::AtMostOnce,
        )))
        .await
        .unwrap();
    assert!(matches!(receive(&mut current).await, Packet::Publish(p)
        if p.payload.as_ref() == b"current connection"));
}

struct ExternalGroupAuth;

impl Authenticator for ExternalGroupAuth {
    fn authenticate(&self, connect: &Connect) -> AuthResult {
        if connect.username.as_deref() == Some("external")
            && connect.password.as_deref() == Some(b"pw")
        {
            AuthResult::Allow
        } else {
            AuthResult::Reject
        }
    }

    fn identity_groups(&self, _connect: &Connect, _principal: &str) -> Vec<String> {
        vec!["ops".into(), "ops".into(), String::new()]
    }
}

#[tokio::test]
async fn injected_listener_auth_resolves_groups_and_enforces_group_acl() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let uri = format!("mqtt://{addr}");
    let acl_path = std::env::temp_dir().join(format!(
        "mqtt-rs-external-auth-acl-{}-{}.json",
        std::process::id(),
        NEXT_ACL_FILE_ID.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::write(
        &acl_path,
        r##"{"groups":[{"group":"ops","publish":["shared/#"],"subscribe":["shared/#"],"deny_publish":["shared/secret/#"]}]}"##,
    )
    .unwrap();
    let config = BrokerConfig {
        listeners: vec![uri.clone()],
        acl_file: Some(acl_path.to_string_lossy().into_owned()),
        require_auth: true,
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    };
    let shared = Arc::new(
        BrokerShared::builder(config)
            .router(Arc::new(Router::new(SharedStrategy::RoundRobin)))
            .listener_auth(&uri, Arc::new(ExternalGroupAuth))
            .build()
            .unwrap(),
    );
    std::fs::remove_file(&acl_path).ok();
    let accept_shared = shared.clone();
    tokio::spawn(async move {
        let _ = mqtt_broker::accept_loop_for_listener(listener, accept_shared, uri).await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut denied = connect("external-denied", "external", true);
    denied.password = Some(Bytes::from_static(b"wrong"));
    let (_, _, ack) = open(&addr, denied).await;
    assert_eq!(ack.reason, ReasonCode::NotAuthorized);

    let mut allowed = connect("external-allowed", "external", true);
    allowed.password = Some(Bytes::from_static(b"pw"));
    let (mut read, mut write, ack) = open(&addr, allowed).await;
    assert_eq!(ack.reason, ReasonCode::Success);

    write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(2),
            requests: vec![
                SubRequest {
                    filter: TopicFilter::new("shared/+").unwrap(),
                    options: SubscribeOptions::new(QoS::AtLeastOnce),
                },
                SubRequest {
                    filter: TopicFilter::new("private/#").unwrap(),
                    options: SubscribeOptions::new(QoS::AtLeastOnce),
                },
            ],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let Packet::Suback(suback) = receive(&mut read).await else {
        panic!("expected suback");
    };
    assert_eq!(suback.entries[0].reason, ReasonCode::GrantedQoS1);
    assert_eq!(suback.entries[1].reason, ReasonCode::NotAuthorized);

    write
        .send(Packet::Publish(
            Publish::new(
                TopicName::new("shared/ok").unwrap(),
                Bytes::from_static(b"group-ok"),
                QoS::AtLeastOnce,
            )
            .packet_id(Some(PacketId(3))),
        ))
        .await
        .unwrap();
    let mut got_publish = false;
    for _ in 0..3 {
        match receive(&mut read).await {
            Packet::Puback(ack) => assert_eq!(ack.reason, ReasonCode::Success),
            Packet::Publish(publish) => {
                assert_eq!(publish.topic.as_str(), "shared/ok");
                got_publish = true;
            }
            other => panic!("unexpected packet {other:?}"),
        }
        if got_publish {
            break;
        }
    }
    assert!(got_publish);

    write
        .send(Packet::Publish(
            Publish::new(
                TopicName::new("shared/secret/x").unwrap(),
                Bytes::from_static(b"denied"),
                QoS::AtLeastOnce,
            )
            .packet_id(Some(PacketId(4))),
        ))
        .await
        .unwrap();
    let denied = tokio::time::timeout(Duration::from_secs(2), read.next())
        .await
        .unwrap();
    match denied {
        Some(Ok(Packet::Puback(ack))) => assert_eq!(ack.reason, ReasonCode::NotAuthorized),
        None | Some(Err(_)) => {}
        other => panic!("unexpected denied publish response: {other:?}"),
    }
}

#[tokio::test]
async fn existing_connection_will_keeps_acl_captured_before_reload() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let uri = format!("mqtt://{addr}");
    let suffix = NEXT_ACL_FILE_ID.fetch_add(1, Ordering::Relaxed);
    let acl_path = std::env::temp_dir().join(format!(
        "mqtt-rs-will-reload-acl-{}-{suffix}.json",
        std::process::id()
    ));
    let write_acl = |publish: &str, subscribe: &str| {
        std::fs::write(
            &acl_path,
            format!(
                "{{\"principals\":[{{\"principal\":\"alice\",\"publish\":[\"{publish}\"],\"subscribe\":[\"{subscribe}\"]}}]}}"
            ),
        )
        .unwrap();
    };
    write_acl("allowed/#", "allowed/#");
    let config = BrokerConfig {
        listeners: vec![uri.clone()],
        acl_file: Some(acl_path.to_string_lossy().into_owned()),
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    };
    let shared = default_shared(config.clone()).unwrap();
    let accept_shared = shared.clone();
    let accept_uri = uri.clone();
    tokio::spawn(async move {
        let _ = mqtt_broker::accept_loop_for_listener(listener, accept_shared, accept_uri).await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let (mut observer_read, mut observer_write, ack) =
        open(&addr, connect("will-observer", "alice", true)).await;
    assert_eq!(ack.reason, ReasonCode::Success);
    observer_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("allowed/#").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let Packet::Suback(suback) = receive(&mut observer_read).await else {
        panic!("expected suback");
    };
    assert_eq!(suback.entries[0].reason, ReasonCode::GrantedQoS1);

    let mut owner_request = connect("will-owner", "alice", true);
    owner_request.will = Some(LastWill {
        topic: TopicName::new("allowed/will").unwrap(),
        payload: Bytes::from_static(b"captured-policy-will"),
        qos: QoS::AtMostOnce,
        retain: false,
        props: Properties::new(),
    });
    let (_owner_read, mut owner_write, ack) = open(&addr, owner_request).await;
    assert_eq!(ack.reason, ReasonCode::Success);

    write_acl("next/#", "#");
    shared.apply_reload(&config).unwrap();

    let mut new_request = connect("will-denied", "alice", true);
    new_request.will = Some(LastWill {
        topic: TopicName::new("allowed/will").unwrap(),
        payload: Bytes::from_static(b"denied-will"),
        qos: QoS::AtMostOnce,
        retain: false,
        props: Properties::new(),
    });
    let (_, _, ack) = open(&addr, new_request).await;
    assert_eq!(ack.reason, ReasonCode::NotAuthorized);

    let _ = owner_write.close().await;
    let delivery = receive(&mut observer_read).await;
    let Packet::Publish(publish) = delivery else {
        panic!("expected captured-policy Will delivery, got {delivery:?}");
    };
    assert_eq!(publish.topic.as_str(), "allowed/will");
    assert_eq!(publish.payload.as_ref(), b"captured-policy-will");
    let _ = std::fs::remove_file(acl_path);
}

#[tokio::test]
async fn reload_changes_new_connections_while_existing_connection_keeps_captured_policy() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let uri = format!("mqtt://{addr}");
    let suffix = NEXT_ACL_FILE_ID.fetch_add(1, Ordering::Relaxed);
    let auth_path = std::env::temp_dir().join(format!(
        "mqtt-rs-reload-auth-{}-{suffix}.json",
        std::process::id()
    ));
    let acl_path = std::env::temp_dir().join(format!(
        "mqtt-rs-reload-acl-{}-{suffix}.json",
        std::process::id()
    ));
    let write_auth = |password: &str| {
        let entry = mqtt_broker::auth_hash::new_auth_entry(
            "alice",
            password,
            mqtt_broker::auth_hash::AUTH_HASH_ITERATIONS,
        );
        std::fs::write(&auth_path, format!("{{\"users\":[{entry}]}}")).unwrap();
    };
    let write_acl = |topic: &str| {
        std::fs::write(
            &acl_path,
            format!(
                "{{\"principals\":[{{\"principal\":\"alice\",\"publish\":[\"{topic}#\"],\"subscribe\":[\"{topic}#\"]}}]}}"
            ),
        )
        .unwrap();
    };
    write_auth("old-password");
    write_acl("allowed/");
    let config = BrokerConfig {
        listeners: vec![uri.clone()],
        auth_file: Some(auth_path.to_string_lossy().into_owned()),
        acl_file: Some(acl_path.to_string_lossy().into_owned()),
        require_auth: true,
        allow_insecure_listener: true,
        ..BrokerConfig::default()
    };
    let shared = default_shared(config.clone()).unwrap();
    let accept_shared = shared.clone();
    let accept_uri = uri.clone();
    tokio::spawn(async move {
        let _ = mqtt_broker::accept_loop_for_listener(listener, accept_shared, accept_uri).await;
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut permitted = connect("existing-client", "alice", true);
    permitted.password = Some(Bytes::from_static(b"old-password"));
    let (mut read, mut write, ack) = open(&addr, permitted).await;
    assert_eq!(ack.reason, ReasonCode::Success);
    write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(1),
            requests: vec![SubRequest {
                filter: TopicFilter::new("allowed/+").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let Packet::Suback(suback) = receive(&mut read).await else {
        panic!("expected suback");
    };
    assert_eq!(suback.entries[0].reason, ReasonCode::GrantedQoS1);

    write_auth("new-password");
    write_acl("next/");
    shared.apply_reload(&config).unwrap();

    let mut old_credentials = connect("new-old-password", "alice", true);
    old_credentials.password = Some(Bytes::from_static(b"old-password"));
    let (_, _, ack) = open(&addr, old_credentials).await;
    assert_eq!(ack.reason, ReasonCode::NotAuthorized);

    let mut new_credentials = connect("new-client", "alice", true);
    new_credentials.password = Some(Bytes::from_static(b"new-password"));
    let (mut new_read, mut new_write, ack) = open(&addr, new_credentials).await;
    assert_eq!(ack.reason, ReasonCode::Success);
    new_write
        .send(Packet::Subscribe(Subscribe {
            packet_id: PacketId(2),
            requests: vec![SubRequest {
                filter: TopicFilter::new("allowed/+").unwrap(),
                options: SubscribeOptions::new(QoS::AtLeastOnce),
            }],
            props: Properties::new(),
        }))
        .await
        .unwrap();
    let Packet::Suback(suback) = receive(&mut new_read).await else {
        panic!("expected suback");
    };
    assert_eq!(suback.entries[0].reason, ReasonCode::NotAuthorized);

    // Existing connection keeps its captured auth/ACL and subscriptions after reload.
    write
        .send(Packet::Publish(
            Publish::new(
                TopicName::new("allowed/topic").unwrap(),
                Bytes::from_static(b"retained-policy"),
                QoS::AtLeastOnce,
            )
            .packet_id(Some(PacketId(3))),
        ))
        .await
        .unwrap();
    let mut got_publish = false;
    let mut got_ack = false;
    for _ in 0..4 {
        match receive(&mut read).await {
            Packet::Puback(puback) => {
                assert_eq!(puback.reason, ReasonCode::Success);
                got_ack = true;
            }
            Packet::Publish(publish) => {
                assert_eq!(publish.topic.as_str(), "allowed/topic");
                got_publish = true;
            }
            other => panic!("unexpected packet {other:?}"),
        }
        if got_publish && got_ack {
            break;
        }
    }
    assert!(got_publish && got_ack);
    let _ = new_write
        .send(Packet::Disconnect(Disconnect {
            reason: ReasonCode::Success,
            props: Properties::new(),
        }))
        .await;
    let _ = std::fs::remove_file(auth_path);
    let _ = std::fs::remove_file(acl_path);
}
