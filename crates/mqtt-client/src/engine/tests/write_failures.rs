use super::*;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

#[derive(Clone, Copy)]
enum Failure {
    Write,
    Flush,
    None,
}

struct TestStream(Failure);

impl mqtt_transport::Stream for TestStream {}

impl AsyncRead for TestStream {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Pending
    }
}

impl AsyncWrite for TestStream {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Poll::Ready(if matches!(self.0, Failure::Write) {
            Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "injected write failure",
            ))
        } else {
            Ok(bytes.len())
        })
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(if matches!(self.0, Failure::Flush) {
            Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "injected flush failure",
            ))
        } else {
            Ok(())
        })
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

fn connection(failure: Failure) -> Connection {
    let stream: Box<dyn mqtt_transport::Stream> = Box::new(TestStream(failure));
    let (read, write) = tokio::io::split(stream);
    let mut config = SessionConfig::new(SessionRole::Client);
    config.keep_alive = Duration::from_secs(2);
    Connection {
        session: Session::new(config),
        subscriptions: crate::engine::subscriptions::PendingSubscriptions::default(),
        persistence: crate::persistence::disabled_handle(),
        read: FramedRead::new(
            read,
            mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
        ),
        write: FramedWrite::new(
            write,
            mqtt_codec::MqttCodec::with_default_limit(ProtocolVersion::V5),
        ),
    }
}

fn unsubscribe_packet() -> Packet {
    Packet::Unsubscribe(Unsubscribe {
        packet_id: mqtt_proto::PacketId(1),
        filters: vec![TopicFilter::new("errors/unsubscribe").unwrap()],
        props: Properties::new(),
    })
}

async fn assert_unsubscribe_failure(failure: Failure) {
    let mut conn = connection(failure);
    let cfg = ClientConfig::new("mqtt://127.0.0.1:1883", "write-failure");
    let (commands, mut receiver) = mpsc::channel(1);
    let (reply, response) = oneshot::channel();
    commands
        .send(QueuedCommand {
            command: Command::Unsubscribe {
                filter: TopicFilter::new("errors/unsubscribe").unwrap(),
                reply,
            },
            _bytes: Arc::new(tokio::sync::Semaphore::new(1))
                .try_acquire_owned()
                .unwrap(),
        })
        .await
        .unwrap();
    let (events, mut event_receiver) = crate::event_queue::channel();
    let driver = tokio::spawn(async move {
        run_connection(
            &mut conn,
            &mut receiver,
            &events,
            &cfg,
            Arc::new(Notify::new()),
            &mut reconnect::Offline::default(),
            mpsc::channel(1).1,
        )
        .await
    });
    let result = tokio::time::timeout(Duration::from_secs(2), response)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(result, Err(ClientError::Io(ref error)) if error.kind() == std::io::ErrorKind::BrokenPipe && error.to_string().contains("injected")),
        "{result:?}"
    );
    assert!(
        !tokio::time::timeout(Duration::from_secs(2), driver)
            .await
            .unwrap()
            .unwrap()
    );
    assert!(matches!(
        event_receiver.recv().await,
        Some(ClientEvent::Disconnected { .. })
    ));
}

#[tokio::test]
async fn unsubscribe_propagates_write_failure_and_exits_connection() {
    assert_unsubscribe_failure(Failure::Write).await;
}

#[tokio::test]
async fn unsubscribe_propagates_flush_failure_and_exits_connection() {
    assert_unsubscribe_failure(Failure::Flush).await;
}

#[tokio::test]
async fn only_completed_writes_refresh_outbound_activity() {
    for failure in [Failure::Write, Failure::Flush, Failure::None] {
        let mut conn = connection(failure);
        conn.session
            .record_outbound(std::time::Instant::now() - Duration::from_secs(3));
        let result = conn.send_packet(unsubscribe_packet()).await;
        let actions = conn.session.handle(Event::Tick, std::time::Instant::now());
        let ping = actions
            .iter()
            .any(|action| matches!(action, Action::Send(Packet::Pingreq)));
        assert_eq!(result.is_ok(), matches!(failure, Failure::None));
        assert_eq!(ping, result.is_err());
    }
}
