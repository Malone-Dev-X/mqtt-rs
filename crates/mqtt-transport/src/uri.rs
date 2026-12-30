//! MQTT URI parsing: `mqtt:// mqtts:// ws:// wss://`.

use std::fmt;

use url::Url;

use crate::error::TransportError;

/// Transport scheme.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Scheme {
    /// Plain TCP.
    Tcp,
    /// TLS over TCP.
    Tls,
    /// Plain WebSocket.
    Ws,
    /// WebSocket over TLS.
    Wss,
}

impl Scheme {
    /// Default port.
    #[must_use]
    pub const fn default_port(self) -> u16 {
        match self {
            Self::Tcp | Self::Ws => 1883,
            Self::Tls | Self::Wss => 8883,
        }
    }

    /// Whether TLS is used.
    #[must_use]
    pub const fn is_tls(self) -> bool {
        matches!(self, Self::Tls | Self::Wss)
    }

    /// Whether this is WebSocket.
    #[must_use]
    pub const fn is_ws(self) -> bool {
        matches!(self, Self::Ws | Self::Wss)
    }
}

impl fmt::Display for Scheme {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Tcp => "mqtt",
            Self::Tls => "mqtts",
            Self::Ws => "ws",
            Self::Wss => "wss",
        })
    }
}

/// Parsed MQTT URI.
///
/// # Examples
///
/// ```
/// use mqtt_transport::{MqttUri, Scheme};
///
/// let uri = MqttUri::parse("mqtts://broker.example:8883/mqtt").unwrap();
/// assert_eq!(uri.scheme, Scheme::Tls);
/// assert_eq!(uri.port, 8883);
/// assert_eq!(uri.path, "/mqtt");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MqttUri {
    /// Connection scheme and transport behaviour.
    pub scheme: Scheme,
    /// Target host name or IP address.
    pub host: String,
    /// Resolved TCP port.
    pub port: u16,
    /// WS path (e.g. `/mqtt`); `/` for TCP.
    pub path: String,
    /// Encoded WebSocket query, preserved without decoding or reordering.
    pub query: Option<String>,
    /// Decoded username from URI userinfo.
    pub username: Option<String>,
    /// Decoded password from URI userinfo.
    pub password: Option<String>,
    /// WebSocket subprotocol (must be mqtt).
    pub subprotocol: Option<String>,
}

impl MqttUri {
    /// Parse a URI string.
    ///
    /// # Errors
    /// Return [`TransportError`] for invalid URIs, unsupported schemes, missing hosts, or unresolved ports.
    pub fn parse(input: &str) -> Result<Self, TransportError> {
        let url = Url::parse(input).map_err(|e| TransportError::InvalidUri(e.to_string()))?;
        let scheme = match url.scheme() {
            "mqtt" => Scheme::Tcp,
            "mqtts" => Scheme::Tls,
            "ws" => Scheme::Ws,
            "wss" => Scheme::Wss,
            other => return Err(TransportError::UnsupportedScheme(other.to_string())),
        };
        let host = url
            .host_str()
            .ok_or(TransportError::MissingHost)?
            .to_string();
        let port = url.port().unwrap_or_else(|| scheme.default_port());
        let mut path = url.path().to_string();
        if path.is_empty() {
            path = "/".to_string();
        }
        let subprotocol = if scheme.is_ws() {
            let sp = url
                .query_pairs()
                .find(|(k, _)| k == "subprotocol")
                .map(|(_, v)| v.to_string());
            match sp.as_deref() {
                Some("mqtt") | None => sp,
                Some(other) => return Err(TransportError::WsSubprotocol(other.to_string())),
            }
        } else {
            None
        };
        Ok(Self {
            scheme,
            host,
            port,
            path,
            query: url.query().map(str::to_owned),
            username: if url.username().is_empty() {
                None
            } else {
                Some(decode_credential(url.username())?)
            },
            password: url.password().map(decode_credential).transpose()?,
            subprotocol,
        })
    }

    /// Listen address `host:port`.
    #[must_use]
    pub fn socket_addr(&self) -> String {
        if self.host.contains(':') && !self.host.starts_with('[') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

fn decode_credential(value: &str) -> Result<String, TransportError> {
    percent_encoding::percent_decode_str(value)
        .decode_utf8()
        .map(std::borrow::Cow::into_owned)
        .map_err(|_| TransportError::InvalidUri("credentials must be valid UTF-8".into()))
}

impl fmt::Display for MqttUri {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}://{}", self.scheme, self.socket_addr())
    }
}
