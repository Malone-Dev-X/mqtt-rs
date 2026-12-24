use super::*;

#[test]
fn empty_websocket_read_completes_without_waiting_for_a_frame() {
    let mut stream = WsByteStream::new(Gate::default());
    let waker = futures::task::noop_waker();
    let mut context = Context::from_waker(&waker);
    let mut buffer = ReadBuf::new(&mut []);
    assert!(matches!(
        Pin::new(&mut stream).poll_read(&mut context, &mut buffer),
        Poll::Ready(Ok(()))
    ));
}

#[tokio::test]
async fn text_websocket_messages_are_rejected_instead_of_silently_skipped()
-> Result<(), Box<dyn std::error::Error>> {
    use futures::SinkExt;
    use tokio_tungstenite::{WebSocketStream, tungstenite::protocol::Role};
    let (client, server) = tokio::io::duplex(1024);
    let mut sender = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
    let receiver = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
    sender.send(WsMsg::Text("invalid".into())).await?;
    sender
        .send(WsMsg::Binary(bytes::Bytes::from_static(b"mqtt")))
        .await?;
    let mut bridge = WsByteStream::new(receiver);
    let mut bytes = [0; 4];
    let Err(error) = bridge.read_exact(&mut bytes).await else {
        return Err("MQTT permits only binary WebSocket data".into());
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    Ok(())
}

#[test]
fn ws_read_reports_transport_errors_and_eof() {
    let waker = futures::task::noop_waker();
    let mut context = Context::from_waker(&waker);
    let mut inner = scripted();
    inner
        .next
        .push_back(Poll::Ready(Some(Err(WsErr::ConnectionClosed))));
    let mut stream = WsByteStream::new(inner);
    let mut buf = [0u8; 4];
    let mut rb = ReadBuf::new(&mut buf);
    let error = match Pin::new(&mut stream).poll_read(&mut context, &mut rb) {
        Poll::Ready(Err(error)) => error,
        _ => unreachable!("the scripted frame yields a transport error"),
    };
    assert_eq!(error.kind(), std::io::ErrorKind::Other);
    // EOF completes the read with zero bytes instead of erroring.
    stream.inner.next.push_back(Poll::Ready(None));
    let mut rb = ReadBuf::new(&mut buf);
    assert!(matches!(
        Pin::new(&mut stream).poll_read(&mut context, &mut rb),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(rb.filled().len(), 0);
}
