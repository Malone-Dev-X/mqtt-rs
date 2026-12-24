use super::*;

#[test]
fn identity_seam_preserves_empty_certificate_precedence() {
    assert!(matches!(
        parse_identity(b"", b""),
        Err(TransportError::TlsConfig(TlsConfigError::EmptyCertificate))
    ));
}
