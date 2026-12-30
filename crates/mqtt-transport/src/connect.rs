//! Client-side transport selection by URI scheme.

use std::sync::Arc;

use tokio::net::TcpStream;
use tokio_tungstenite::{Connector, connect_async, connect_async_tls_with_config};

use crate::tls::{build_client_connector, build_client_tls_config};
use crate::websocket::build_ws_request;
use crate::{MqttUri, Scheme, Stream, TransportConfig, TransportError, WsByteStream};

/// Establish a client connection by URI scheme.
///
/// # Errors
/// Return [`TransportError`] on invalid URI or connection failure.
pub async fn connect(
    uri: &MqttUri,
    cfg: &TransportConfig,
) -> Result<Box<dyn Stream>, TransportError> {
    match uri.scheme {
        Scheme::Tcp => {
            let tcp = TcpStream::connect(uri.socket_addr()).await?;
            Ok(Box::new(tcp))
        }
        Scheme::Tls => {
            let tcp = TcpStream::connect(uri.socket_addr()).await?;
            let connector = build_client_connector(cfg)?;
            let server = tls_server_name(&uri.host)?;
            let tls = connector.connect(server, tcp).await?;
            Ok(Box::new(tls))
        }
        Scheme::Ws | Scheme::Wss => {
            let request = build_ws_request(uri)?;
            let (ws, _) = if uri.scheme.is_tls() {
                let connector = Connector::Rustls(Arc::new(build_client_tls_config(cfg)?));
                connect_async_tls_with_config(request, None, false, Some(connector))
                    .await
                    .map_err(|e| TransportError::Connect(e.to_string()))?
            } else {
                connect_async(request)
                    .await
                    .map_err(|e| TransportError::Connect(e.to_string()))?
            };
            Ok(Box::new(WsByteStream::new(ws)))
        }
    }
}

fn tls_server_name(host: &str) -> Result<rustls::pki_types::ServerName<'static>, TransportError> {
    let host = host
        .strip_prefix('[')
        .and_then(|value| value.strip_suffix(']'))
        .unwrap_or(host);
    rustls::pki_types::ServerName::try_from(host.to_owned())
        .map_err(|error| TransportError::Connect(format!("invalid server name: {error}")))
}

#[cfg(test)]
mod tests;
