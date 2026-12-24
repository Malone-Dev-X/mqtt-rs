use super::*;

#[test]
fn tls_material_configuration_errors_are_typed() {
    use crate::TlsConfigError;

    let empty_ca = crate::tls::build_client_tls_config(&TransportConfig {
        ca_pem: Some(Vec::new()),
        ..TransportConfig::default()
    });
    assert!(matches!(
        empty_ca,
        Err(TransportError::TlsConfig(TlsConfigError::EmptyCa))
    ));

    // Nonempty CA material with no CERTIFICATE section yields no roots.
    let no_ca_certs = crate::tls::build_client_tls_config(&TransportConfig {
        ca_pem: Some(b"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n".to_vec()),
        ..TransportConfig::default()
    });
    assert!(matches!(
        no_ca_certs,
        Err(TransportError::TlsConfig(TlsConfigError::NoCaCertificates))
    ));

    let empty_client_cert = crate::tls::build_client_tls_config(&TransportConfig {
        ca_pem: Some(CA.to_vec()),
        client_cert_pem: Some(Vec::new()),
        client_key_pem: Some(CLIENT_KEY.to_vec()),
    });
    assert!(matches!(
        empty_client_cert,
        Err(TransportError::TlsConfig(TlsConfigError::EmptyCertificate))
    ));

    let empty_client_key = crate::tls::build_client_tls_config(&TransportConfig {
        ca_pem: Some(CA.to_vec()),
        client_cert_pem: Some(CLIENT_CERT.to_vec()),
        client_key_pem: Some(Vec::new()),
    });
    assert!(matches!(
        empty_client_key,
        Err(TransportError::TlsConfig(TlsConfigError::EmptyPrivateKey))
    ));

    // Client certificate material without a CERTIFICATE section is rejected.
    let no_certs = crate::tls::build_client_tls_config(&TransportConfig {
        ca_pem: Some(CA.to_vec()),
        client_cert_pem: Some(
            b"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n".to_vec(),
        ),
        client_key_pem: Some(CLIENT_KEY.to_vec()),
    });
    assert!(matches!(
        no_certs,
        Err(TransportError::TlsConfig(TlsConfigError::NoCertificates))
    ));

    let no_key = crate::tls::build_client_tls_config(&TransportConfig {
        ca_pem: Some(CA.to_vec()),
        client_cert_pem: Some(CLIENT_CERT.to_vec()),
        client_key_pem: Some(b"not-a-key".to_vec()),
    });
    assert!(matches!(
        no_key,
        Err(TransportError::TlsConfig(TlsConfigError::NoPrivateKey))
    ));

    let missing_key = crate::tls::build_server_acceptor(&ListenerConfig {
        cert_pem: Some(SERVER_CERT.to_vec()),
        ..ListenerConfig::default()
    });
    assert!(matches!(
        missing_key,
        Err(TransportError::TlsConfig(TlsConfigError::MissingPrivateKey))
    ));

    let empty_server_key = crate::tls::build_server_acceptor(&ListenerConfig {
        cert_pem: Some(SERVER_CERT.to_vec()),
        key_pem: Some(Vec::new()),
        ..ListenerConfig::default()
    });
    assert!(matches!(
        empty_server_key,
        Err(TransportError::TlsConfig(TlsConfigError::EmptyPrivateKey))
    ));

    let empty_client_ca = crate::tls::build_server_acceptor(&ListenerConfig {
        cert_pem: Some(SERVER_CERT.to_vec()),
        key_pem: Some(SERVER_KEY.to_vec()),
        client_ca_pem: Some(Vec::new()),
    });
    assert!(matches!(
        empty_client_ca,
        Err(TransportError::TlsConfig(TlsConfigError::EmptyClientCa))
    ));

    let no_client_ca_certs = crate::tls::build_server_acceptor(&ListenerConfig {
        cert_pem: Some(SERVER_CERT.to_vec()),
        key_pem: Some(SERVER_KEY.to_vec()),
        client_ca_pem: Some(
            b"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n".to_vec(),
        ),
    });
    assert!(matches!(
        no_client_ca_certs,
        Err(TransportError::TlsConfig(
            TlsConfigError::NoClientCaCertificates
        ))
    ));

    let no_server_certs = crate::tls::build_server_acceptor(&ListenerConfig {
        cert_pem: Some(b"not-a-certificate".to_vec()),
        key_pem: Some(SERVER_KEY.to_vec()),
        ..ListenerConfig::default()
    });
    assert!(matches!(
        no_server_certs,
        Err(TransportError::TlsConfig(TlsConfigError::NoCertificates))
    ));
}

#[test]
fn identity_error_precedence_and_one_sided_client_configuration() {
    use crate::TlsConfigError;
    for (cert, key, expected) in [
        (
            b"".as_slice(),
            b"".as_slice(),
            TlsConfigError::EmptyCertificate,
        ),
        (
            b"garbage".as_slice(),
            b"".as_slice(),
            TlsConfigError::EmptyPrivateKey,
        ),
        (
            b"garbage".as_slice(),
            b"garbage".as_slice(),
            TlsConfigError::NoPrivateKey,
        ),
        (
            b"garbage".as_slice(),
            SERVER_KEY,
            TlsConfigError::NoCertificates,
        ),
    ] {
        let client = crate::tls::build_client_tls_config(&TransportConfig {
            ca_pem: Some(CA.to_vec()),
            client_cert_pem: Some(cert.to_vec()),
            client_key_pem: Some(key.to_vec()),
        });
        let server = crate::tls::build_server_acceptor(&ListenerConfig {
            cert_pem: Some(cert.to_vec()),
            key_pem: Some(key.to_vec()),
            ..ListenerConfig::default()
        });
        let expected_kind = core::mem::discriminant(&expected);
        let expected_text = TransportError::TlsConfig(expected).to_string();
        for error in [client.err().unwrap(), server.err().unwrap()] {
            assert_eq!(error.to_string(), expected_text);
            let TransportError::TlsConfig(actual) = error else {
                unreachable!("identity errors retain their typed configuration variant");
            };
            assert_eq!(core::mem::discriminant(&actual), expected_kind);
        }
    }
    for (cert, key) in [(Some(Vec::new()), None), (None, Some(Vec::new()))] {
        assert!(
            crate::tls::build_client_tls_config(&TransportConfig {
                ca_pem: Some(CA.to_vec()),
                client_cert_pem: cert,
                client_key_pem: key,
            })
            .is_ok()
        );
    }
}
