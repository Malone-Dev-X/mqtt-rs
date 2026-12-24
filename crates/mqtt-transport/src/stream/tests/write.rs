use super::*;

#[test]
fn pending_ws_sink_does_not_accept_or_duplicate_bytes() {
    let mut stream = WsByteStream::new(Gate::default());
    let waker = futures::task::noop_waker();
    let mut context = Context::from_waker(&waker);
    assert!(
        Pin::new(&mut stream)
            .poll_write(&mut context, b"mqtt")
            .is_pending()
    );
    assert!(stream.inner.sent.is_empty());
    stream.inner.ready = true;
    assert!(matches!(
        Pin::new(&mut stream).poll_write(&mut context, b"mqtt"),
        Poll::Ready(Ok(4))
    ));
    assert_eq!(
        stream.inner.sent,
        vec![WsMsg::Binary(bytes::Bytes::from_static(b"mqtt"))]
    );
}

#[test]
fn ws_write_reports_sink_errors_and_pending_states() {
    let waker = futures::task::noop_waker();
    let mut context = Context::from_waker(&waker);
    let mut inner = scripted();
    inner.ready_fails = true;
    let mut stream = WsByteStream::new(inner);
    assert!(matches!(
        Pin::new(&mut stream).poll_write(&mut context, b"x"),
        Poll::Ready(Err(_))
    ));
    let mut inner = scripted();
    inner.send_fails = true;
    let mut stream = WsByteStream::new(inner);
    assert!(matches!(
        Pin::new(&mut stream).poll_write(&mut context, b"x"),
        Poll::Ready(Err(_))
    ));
    let mut inner = scripted();
    inner.flush_pending = true;
    inner.close_fails = true;
    let mut stream = WsByteStream::new(inner);
    assert!(Pin::new(&mut stream).poll_flush(&mut context).is_pending());
    assert!(matches!(
        Pin::new(&mut stream).poll_shutdown(&mut context),
        Poll::Ready(Err(_))
    ));
}

#[test]
fn ws_write_flushes_and_shuts_down_when_ready() {
    let waker = futures::task::noop_waker();
    let mut context = Context::from_waker(&waker);
    let mut stream = WsByteStream::new(scripted());
    assert!(matches!(
        Pin::new(&mut stream).poll_flush(&mut context),
        Poll::Ready(Ok(()))
    ));
    assert!(matches!(
        Pin::new(&mut stream).poll_shutdown(&mut context),
        Poll::Ready(Ok(()))
    ));
}
