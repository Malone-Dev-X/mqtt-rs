#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::*;

use rustls::pki_types::ServerName;

#[test]
fn tls_server_name_accepts_bracketed_ipv6_literals() {
    let name = tls_server_name("[::1]").unwrap();
    assert_eq!(name, ServerName::try_from("::1".to_owned()).unwrap());
    assert!(matches!(name, ServerName::IpAddress(_)));
}

#[test]
fn tls_server_name_preserves_dns_names() {
    let name = tls_server_name("broker.example").unwrap();
    assert!(matches!(name, ServerName::DnsName(domain) if domain.as_ref() == "broker.example"));
}
