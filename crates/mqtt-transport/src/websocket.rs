//! WebSocket socket capabilities and MQTT subprotocol negotiation.

use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::{WebSocketStream, accept_hdr_async};

use crate::{MqttUri, TransportError};

#[cfg(test)]
mod tests;

/// WS message/error types (client and server share tungstenite types).
pub(crate) type WsMsg = tokio_tungstenite::tungstenite::Message;
type WsErr = tokio_tungstenite::tungstenite::Error;

/// Socket capabilities required by WS streams (satisfied by client connect and server accept).
/// `WebSocketStream` implements only `futures::Stream`/`Sink`; [`crate::WsByteStream`] supplies
/// `AsyncRead`/`AsyncWrite`, so no tokio Async* bounds are required here.
pub trait WsStreamSocket:
    Unpin
    + Send
    + 'static
    + futures::Stream<Item = Result<WsMsg, WsErr>>
    + futures::Sink<WsMsg, Error = WsErr>
{
}

impl<T> WsStreamSocket for T where
    T: Unpin
        + Send
        + 'static
        + futures::Stream<Item = Result<WsMsg, WsErr>>
        + futures::Sink<WsMsg, Error = WsErr>
{
}

/// Build a WS handshake request (mqtt subprotocol required).
pub(crate) fn build_ws_request(
    uri: &MqttUri,
) -> Result<tokio_tungstenite::tungstenite::handshake::client::Request, TransportError> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let ws_scheme = if uri.scheme.is_tls() { "wss" } else { "ws" };
    let mut url = format!("{ws_scheme}://{}{}", uri.socket_addr(), uri.path);
    if let Some(query) = &uri.query {
        url.push('?');
        url.push_str(query);
    }
    let mut req = url
        .into_client_request()
        .map_err(|e| TransportError::InvalidUri(e.to_string()))?;
    req.headers_mut().insert(
        http::header::SEC_WEBSOCKET_PROTOCOL,
        http::HeaderValue::from_static("mqtt"),
    );
    Ok(req)
}

/// WebSocket subprotocol gate (`accept_hdr_async` `Callback`): require `mqtt` or reject.
/// Free function to scope allow to tungstenite's fixed large `Err` (`http::Response<Option<String>>`).
#[allow(clippy::result_large_err)]
fn ws_subprotocol_gate(
    req: &http::Request<()>,
    mut resp: http::Response<()>,
) -> std::result::Result<http::Response<()>, http::Response<Option<String>>> {
    let is_mqtt = req
        .headers()
        .get_all(http::header::SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|protocol| protocol.trim() == "mqtt");
    if is_mqtt {
        resp.headers_mut().insert(
            http::header::SEC_WEBSOCKET_PROTOCOL,
            http::HeaderValue::from_static("mqtt"),
        );
        Ok(resp)
    } else {
        let mut error = http::Response::new(Some(
            "Sec-WebSocket-Protocol must include 'mqtt'".to_string(),
        ));
        *error.status_mut() = http::StatusCode::BAD_REQUEST;
        Err(error)
    }
}

/// Server WS handshake requiring the `mqtt` subprotocol (reject otherwise).
pub(crate) async fn accept_ws_mqtt<S>(stream: S) -> Result<WebSocketStream<S>, TransportError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    accept_hdr_async(stream, ws_subprotocol_gate)
        .await
        .map_err(|e| TransportError::Connect(e.to_string()))
}
