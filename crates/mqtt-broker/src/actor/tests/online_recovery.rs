use super::*;
use futures::{SinkExt, StreamExt};
use mqtt_proto::packet::{Puback, SubRequest, Subscribe};
use mqtt_proto::{PacketId, TopicFilter, TopicName};

#[tokio::test]
async fn accepted_online_messages_survive_disconnect_and_takeover()
-> Result<(), Box<dyn std::error::Error>> {
    for takeover in [false, true] {
        let shared = default_shared(BrokerConfig::default()).unwrap();
        let mut connect = Connect::new(ProtocolVersion::V5, "durable").clean_start(false);
        connect
            .props
            .insert(Property::SessionExpiryInterval(60))
            .unwrap();
        connect.props.insert(Property::ReceiveMaximum(1)).unwrap();
        let (mut subscriber, subscriber_task) =
            super::will_lifecycle::open(&shared, connect.clone()).await;
        subscriber
            .send(Packet::Subscribe(Subscribe {
                packet_id: PacketId(1),
                requests: vec![SubRequest {
                    filter: TopicFilter::new("online/#").unwrap(),
                    options: SubscribeOptions::new(QoS::AtLeastOnce),
                }],
                props: Properties::new(),
            }))
            .await
            .unwrap();
        assert!(matches!(
            subscriber.next().await,
            Some(Ok(Packet::Suback(_)))
        ));
        let (mut publisher, publisher_task) =
            super::will_lifecycle::open(&shared, Connect::new(ProtocolVersion::V5, "producer"))
                .await;
        for (id, payload) in [(1, b"first".as_slice()), (2, b"second".as_slice())] {
            publisher
                .send(Packet::Publish(
                    Publish::new(
                        TopicName::new("online/topic").unwrap(),
                        Bytes::copy_from_slice(payload),
                        QoS::AtLeastOnce,
                    )
                    .packet_id(Some(PacketId(id))),
                ))
                .await
                .unwrap();
            assert!(matches!(
                publisher.next().await,
                Some(Ok(Packet::Puback(_)))
            ));
        }
        assert!(
            matches!(subscriber.next().await, Some(Ok(Packet::Publish(p))) if p.payload.as_ref() == b"first")
        );
        if !takeover {
            drop(subscriber);
            subscriber_task.await.unwrap();
            let queued = shared.messages.next_offline("durable").unwrap();
            assert!(
                queued.is_some(),
                "accepted second message lost on disconnect"
            );
            assert_eq!(queued.unwrap().message.payload.as_ref(), b"second");
        }
        let (mut resumed, resumed_task) = super::will_lifecycle::open(&shared, connect).await;
        for (payload, dup) in [(b"first".as_slice(), true), (b"second".as_slice(), false)] {
            let packet = tokio::time::timeout(Duration::from_secs(1), resumed.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let Packet::Publish(publish) = packet else {
                return Err("expected replayed PUBLISH".into());
            };
            assert_eq!(publish.payload.as_ref(), payload, "takeover={takeover}");
            assert_eq!(publish.dup, dup);
            resumed
                .send(Packet::Puback(Puback {
                    packet_id: publish.packet_id.unwrap(),
                    reason: ReasonCode::Success,
                    props: Properties::new(),
                }))
                .await
                .unwrap();
        }
        drop(resumed);
        resumed_task.await.unwrap();
        drop(publisher);
        publisher_task.await.unwrap();
    }
    Ok(())
}
