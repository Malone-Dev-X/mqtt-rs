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
