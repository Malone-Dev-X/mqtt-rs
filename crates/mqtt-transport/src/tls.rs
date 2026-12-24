//! TLS trust stores, client identity, and server certificate verification.

use std::sync::Arc;

use rustls::pki_types::pem::{Error as PemError, PemObject};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::{ListenerConfig, TlsConfigError, TransportConfig, TransportError};

fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
}

pub(crate) fn build_client_tls_config(
    cfg: &TransportConfig,
) -> Result<rustls::ClientConfig, TransportError> {
    let root_store = client_roots(cfg.ca_pem.as_deref())?;
    let builder = rustls::ClientConfig::builder_with_provider(crypto_provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| TransportError::TlsMaterial(Box::new(e)))?
        .with_root_certificates(root_store);
    let tls_cfg = if let (Some(cert), Some(key)) = (&cfg.client_cert_pem, &cfg.client_key_pem) {
        let (certs, key) = parse_identity(cert, key)?;
        builder
            .with_client_auth_cert(certs, key)
            .map_err(|e| TransportError::TlsMaterial(Box::new(e)))?
    } else {
        builder.with_no_client_auth()
    };
    Ok(tls_cfg)
}

/// Outbound trust store: an explicit CA replaces the bundled public roots.
///
/// Without `ca_pem` the client must still verify public brokers such as `mqtts://broker.hivemq.com`,
/// so the bundled Mozilla roots from `webpki-roots` are the default; an empty store rejected every
/// public certificate as `UnknownIssuer`.
pub(crate) fn client_roots(ca: Option<&[u8]>) -> Result<rustls::RootCertStore, TransportError> {
    let mut root_store = rustls::RootCertStore::empty();
    let Some(ca) = ca else {
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        return Ok(root_store);
    };
    if ca.is_empty() {
        return Err(TransportError::TlsConfig(TlsConfigError::EmptyCa));
    }
    let mut count = 0;
    for cert in rustls::pki_types::CertificateDer::pem_slice_iter(ca) {
        let cert = cert.map_err(|e| TransportError::TlsMaterial(Box::new(e)))?;
        root_store
            .add(cert)
            .map_err(|e| TransportError::TlsMaterial(Box::new(e)))?;
        count += 1;
    }
    if count == 0 {
        // Fail secure: nonempty ca_pem without parseable certificates (garbage/truncated) rejects
        // the connection instead of silently using an empty trust store.
        return Err(TransportError::TlsConfig(TlsConfigError::NoCaCertificates));
    }
    Ok(root_store)
}

pub(crate) fn build_client_connector(
    cfg: &TransportConfig,
) -> Result<TlsConnector, TransportError> {
    Ok(TlsConnector::from(Arc::new(build_client_tls_config(cfg)?)))
}

pub(crate) fn build_server_acceptor(cfg: &ListenerConfig) -> Result<TlsAcceptor, TransportError> {
    let cert = cfg.cert_pem.as_ref().ok_or(TransportError::TlsConfig(
        TlsConfigError::MissingCertificate,
    ))?;
    let key = cfg
        .key_pem
        .as_ref()
        .ok_or(TransportError::TlsConfig(TlsConfigError::MissingPrivateKey))?;
    let (certs, key) = parse_identity(cert, key)?;
    let provider = crypto_provider();
    let builder = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| TransportError::TlsMaterial(Box::new(e)))?;
    // mTLS: nonempty `client_ca_pem` means the broker **requires** a verified client certificate;
    // default = with_no_client_auth (no client authentication).
    let verifier: Option<Arc<dyn rustls::server::danger::ClientCertVerifier>> =
        match &cfg.client_ca_pem {
            Some(ca) => {
                if ca.is_empty() {
                    return Err(TransportError::TlsConfig(TlsConfigError::EmptyClientCa));
                }
                let mut roots = rustls::RootCertStore::empty();
                for c in rustls::pki_types::CertificateDer::pem_slice_iter(ca) {
                    roots
                        .add(c.map_err(|e| TransportError::TlsMaterial(Box::new(e)))?)
                        .map_err(|e| TransportError::TlsMaterial(Box::new(e)))?;
                }
                if roots.is_empty() {
                    return Err(TransportError::TlsConfig(
                        TlsConfigError::NoClientCaCertificates,
                    ));
                }
                Some(
                    rustls::server::WebPkiClientVerifier::builder_with_provider(
                        Arc::new(roots),
                        provider,
                    )
                    .build()
                    .map_err(|e| TransportError::TlsMaterial(Box::new(e)))?,
                )
            }
            None => None,
        };
    let builder = match verifier {
        Some(v) => builder.with_client_cert_verifier(v),
        None => builder.with_no_client_auth(),
    };
    let tls_cfg = builder
        .with_single_cert(certs, key)
        .map_err(|e| TransportError::TlsMaterial(Box::new(e)))?;
    Ok(TlsAcceptor::from(Arc::new(tls_cfg)))
}

fn parse_identity(
    cert: &[u8],
    key: &[u8],
) -> Result<
    (
        Vec<rustls::pki_types::CertificateDer<'static>>,
        rustls::pki_types::PrivateKeyDer<'static>,
    ),
    TransportError,
> {
    if cert.is_empty() {
        return Err(TransportError::TlsConfig(TlsConfigError::EmptyCertificate));
    }
    if key.is_empty() {
        return Err(TransportError::TlsConfig(TlsConfigError::EmptyPrivateKey));
    }
    let certs: Vec<_> = rustls::pki_types::CertificateDer::pem_slice_iter(cert)
        .collect::<Result<_, _>>()
        .map_err(|e| TransportError::TlsMaterial(Box::new(e)))?;
    let key = match rustls::pki_types::PrivateKeyDer::from_pem_slice(key) {
        Ok(key) => key,
        Err(PemError::NoItemsFound) => {
            return Err(TransportError::TlsConfig(TlsConfigError::NoPrivateKey));
        }
        Err(error) => return Err(TransportError::TlsMaterial(Box::new(error))),
    };
    if certs.is_empty() {
        return Err(TransportError::TlsConfig(TlsConfigError::NoCertificates));
    }
    Ok((certs, key))
}

#[cfg(test)]
mod tests;
