//! Minimal OTLP/HTTP protobuf client with optional custom CA and bounded timeouts.

use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::config::OtlpConfig;
use crate::error::BrokerError;

pub(crate) struct OtlpClient {
    endpoint: url::Url,
    headers: std::collections::BTreeMap<String, String>,
    timeout: Duration,
    tls: Option<TlsConnector>,
}

impl OtlpClient {
    pub(crate) fn new(config: &OtlpConfig) -> Result<Self, BrokerError> {
        let endpoint = url::Url::parse(&config.endpoint)
            .map_err(|_| BrokerError::Otlp("invalid OTLP endpoint".to_owned()))?;
        let custom_roots = config
            .tls_ca
            .as_deref()
            .map(load_custom_roots)
            .transpose()?;
        let tls = if endpoint.scheme() == "https" {
            Some(build_tls_connector(custom_roots)?)
        } else {
            None
        };
        Ok(Self {
            endpoint,
            headers: config.headers.clone(),
            timeout: config.timeout,
            tls,
        })
    }

    pub(crate) async fn post(&self, signal_path: &str, body: &[u8]) -> Result<(), String> {
        let request = tokio::time::timeout(self.timeout, self.exchange(signal_path, body));
        match request.await {
            Ok(result) => result,
            Err(_) => Err(format!("request timed out after {:?}", self.timeout)),
        }
    }

    async fn exchange(&self, signal_path: &str, body: &[u8]) -> Result<(), String> {
        let host_raw = self
            .endpoint
            .host_str()
            .ok_or_else(|| "endpoint has no host".to_owned())?;
        let host = host_raw
            .strip_prefix('[')
            .and_then(|value| value.strip_suffix(']'))
            .unwrap_or(host_raw);
        let port = self
            .endpoint
            .port_or_known_default()
            .ok_or_else(|| "endpoint has no port".to_owned())?;
        let tcp = TcpStream::connect((host, port))
            .await
            .map_err(|error| format!("connect failed: {error}"))?;
        let mut stream: Box<dyn AsyncStream> = match &self.tls {
            Some(connector) => {
                let server_name = rustls::pki_types::ServerName::try_from(host.to_owned())
                    .map_err(|_| "invalid TLS server name".to_owned())?;
                let tls = connector
                    .connect(server_name, tcp)
                    .await
                    .map_err(|error| format!("TLS handshake failed: {error}"))?;
                Box::new(tls)
            }
            None => Box::new(tcp),
        };
        let path = request_path(&self.endpoint, signal_path);
        let host_header = if host_raw.contains(':') && !host_raw.starts_with('[') {
            format!("[{host_raw}]")
        } else {
            host_raw.to_owned()
        };
        let host_header = if let Some(port) = self.endpoint.port() {
            format!("{host_header}:{port}")
        } else {
            host_header
        };
        let mut head = format!(
            "POST {path} HTTP/1.1\r\nHost: {host_header}\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\nConnection: close\r\nUser-Agent: mqtt-rs/{}\r\n",
            body.len(),
            env!("CARGO_PKG_VERSION")
        );
        for (name, value) in &self.headers {
            head.push_str(name);
            head.push_str(": ");
            head.push_str(value);
            head.push_str("\r\n");
        }
        head.push_str("\r\n");
        stream
            .write_all(head.as_bytes())
            .await
            .map_err(|error| format!("request write failed: {error}"))?;
        stream
            .write_all(body)
            .await
            .map_err(|error| format!("request body write failed: {error}"))?;
        stream
            .flush()
            .await
            .map_err(|error| format!("request flush failed: {error}"))?;
        let status = read_status(&mut stream).await?;
        if (200..300).contains(&status) {
            Ok(())
        } else {
            Err(format!("collector returned HTTP {status}"))
        }
    }
}

trait AsyncStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncStream for T {}

async fn read_status(stream: &mut dyn AsyncStream) -> Result<u16, String> {
    let mut buffer = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    loop {
        let read = stream
            .read(&mut chunk)
            .await
            .map_err(|error| format!("response read failed: {error}"))?;
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
        if header_end(&buffer).is_some() {
            break;
        }
        if buffer.len() > 16 * 1024 {
            return Err("response headers too large".to_owned());
        }
    }
    let head = std::str::from_utf8(&buffer).map_err(|_| "response is not UTF-8".to_owned())?;
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| "malformed HTTP status line".to_owned())?;
    Ok(status)
}

fn header_end(buffer: &[u8]) -> Option<usize> {
    buffer
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|position| position + 4)
}

fn request_path(endpoint: &url::Url, signal_path: &str) -> String {
    let base = endpoint.path().trim_end_matches('/');
    if base.is_empty() {
        signal_path.to_owned()
    } else {
        format!("{base}/{}", signal_path.trim_start_matches('/'))
    }
}

fn load_custom_roots(path: &str) -> Result<rustls::RootCertStore, BrokerError> {
    use rustls::pki_types::CertificateDer;
    use rustls::pki_types::pem::PemObject;

    let bytes = std::fs::read(path)
        .map_err(|_| BrokerError::Otlp("unable to read OTLP CA certificate".to_owned()))?;
    let mut roots = rustls::RootCertStore::empty();
    let mut count = 0usize;
    for cert in CertificateDer::pem_slice_iter(&bytes) {
        let cert = cert.map_err(|_| BrokerError::Otlp("invalid OTLP CA certificate".to_owned()))?;
        roots
            .add(cert)
            .map_err(|_| BrokerError::Otlp("unusable OTLP CA certificate".to_owned()))?;
        count += 1;
    }
    if count == 0 {
        return Err(BrokerError::Otlp(
            "OTLP CA certificate contains no certificates".to_owned(),
        ));
    }
    Ok(roots)
}

fn build_tls_connector(
    custom_roots: Option<rustls::RootCertStore>,
) -> Result<TlsConnector, BrokerError> {
    let roots = match custom_roots {
        Some(roots) => roots,
        None => {
            let mut roots = rustls::RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            roots
        }
    };
    let provider = rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()));
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|_| BrokerError::Otlp("OTLP TLS setup failed".to_owned()))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(config)))
}
