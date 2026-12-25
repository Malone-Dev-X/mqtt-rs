use super::*;
use mqtt_proto::packet::{Suback, SubackEntry};

mod failures;

type Pending = tokio::task::JoinHandle<Result<(), ClientError>>;

async fn ready(listener: &TcpListener, events: &mut crate::EventReceiver, resumed: bool) -> Peer {
    let (mut peer, _) = accept(listener).await;
    let mut ack = connack(Some(METHOD), Some(b"server-proof"));
    if let Packet::Connack(ack) = &mut ack {
        ack.session_present = resumed;
    }
    peer.send(ack).await.unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap(),
        Some(ClientEvent::Connected)
    ));
    peer
}

async fn online() -> (Client, crate::EventReceiver, Peer, Arc<Trace>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trace = Arc::new(Trace::default());
    let (client, mut events) = Client::connect(configured(&listener, &trace))
        .await
        .unwrap();
    let peer = ready(&listener, &mut events, false).await;
    (client, events, peer, trace)
}

async fn expect_auth(peer: &mut Peer, reason: ReasonCode, data: &[u8]) {
    let Packet::Auth(auth) = packet(peer).await else {
        panic!("expected AUTH")
    };
    assert_eq!(auth.reason, reason);
    assert_eq!(
        auth.props.get(PropertyId::AuthenticationMethod),
        Some(&Property::AuthenticationMethod(METHOD.into()))
    );
    assert_eq!(auth.data.as_ref(), data);
}

async fn start(client: &Client, peer: &mut Peer) -> Pending {
    let client = client.clone();
    let pending = tokio::spawn(async move { client.reauthenticate().await });
    expect_auth(peer, ReasonCode::Reauthenticate, b"client-initial").await;
    pending
}

async fn success(peer: &mut Peer) {
    peer.send(challenge(
        ReasonCode::Success,
        Some(METHOD),
        b"server-proof",
    ))
    .await
    .unwrap();
}

#[tokio::test]
async fn multiple_rounds_allow_traffic_and_reject_overlap() {
    let (client, _events, mut peer, trace) = online().await;
    let pending = start(&client, &mut peer).await;
    assert!(matches!(
        futures::FutureExt::now_or_never(client.reauthenticate()),
        Some(Err(ClientError::ReauthenticationInProgress))
    ));
    for (input, output) in [
        (b"challenge-1", b"response-1"),
        (b"challenge-2", b"response-2"),
    ] {
        peer.send(challenge(
            ReasonCode::ContinueAuthentication,
            Some(METHOD),
            input,
        ))
        .await
        .unwrap();
        expect_auth(&mut peer, ReasonCode::ContinueAuthentication, output).await;
    }
    client
        .publish("during", b"data", QoS::AtMostOnce, false)
        .await
        .unwrap();
    assert!(matches!(packet(&mut peer).await, Packet::Publish(_)));
    let subscriber = client.clone();
    let sub = tokio::spawn(async move { subscriber.subscribe("during", QoS::AtMostOnce).await });
    let Packet::Subscribe(req) = packet(&mut peer).await else {
        panic!("expected SUBSCRIBE")
    };
    peer.send(Packet::Suback(Suback {
        packet_id: req.packet_id,
        entries: vec![SubackEntry {
            reason: ReasonCode::Success,
        }],
        props: Properties::new(),
    }))
    .await
    .unwrap();
    sub.await.unwrap().unwrap();
    assert!(!pending.is_finished());
    success(&mut peer).await;
    pending.await.unwrap().unwrap();
    let next = start(&client, &mut peer).await;
    success(&mut peer).await;
    next.await.unwrap().unwrap();
    assert_eq!(trace.created.load(Ordering::SeqCst), 3);
    assert_eq!(
        *trace.final_data.lock().unwrap(),
        vec![b"server-proof".to_vec(); 3]
    );
    client.disconnect().await;
}

#[tokio::test]
async fn cancellation_keeps_exchange_alive_and_disconnect_interrupts_next() {
    let (client, _events, mut peer, trace) = online().await;
    let pending = start(&client, &mut peer).await;
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    peer.send(challenge(
        ReasonCode::ContinueAuthentication,
        Some(METHOD),
        b"repeat",
    ))
    .await
    .unwrap();
    expect_auth(&mut peer, ReasonCode::ContinueAuthentication, b"response").await;
    success(&mut peer).await;
    timeout(Duration::from_secs(2), async {
        while trace.final_data.lock().unwrap().len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let next = start(&client, &mut peer).await;
    timeout(Duration::from_secs(1), client.disconnect())
        .await
        .unwrap();
    assert!(matches!(
        next.await.unwrap(),
        Err(ClientError::NotConnected | ClientError::ShuttingDown)
    ));
}

#[tokio::test]
async fn offline_and_reconnect_discard_exchange_but_replay_publish() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trace = Arc::new(Trace::default());
    let (client, mut events) = Client::connect(configured(&listener, &trace))
        .await
        .unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(1), client.reauthenticate())
            .await
            .unwrap(),
        Err(ClientError::NotConnected)
    ));
    let mut peer = ready(&listener, &mut events, false).await;
    let pending = start(&client, &mut peer).await;
    client
        .publish("inflight", b"held", QoS::AtLeastOnce, false)
        .await
        .unwrap();
    let Packet::Publish(original) = packet(&mut peer).await else {
        panic!("expected PUBLISH")
    };
    drop(peer);
    assert!(matches!(
        pending.await.unwrap(),
        Err(ClientError::NotConnected)
    ));
    assert!(matches!(
        events.recv().await,
        Some(ClientEvent::Disconnected { .. })
    ));
    assert!(matches!(
        client.reauthenticate().await,
        Err(ClientError::NotConnected)
    ));
    client.reconnect_now();
    let mut peer = ready(&listener, &mut events, true).await;
    assert!(
        matches!(packet(&mut peer).await, Packet::Publish(p) if p.dup && p.packet_id == original.packet_id)
    );
    let next = start(&client, &mut peer).await;
    success(&mut peer).await;
    next.await.unwrap().unwrap();
    assert_eq!(trace.created.load(Ordering::SeqCst), 4);
    client.disconnect().await;
}
