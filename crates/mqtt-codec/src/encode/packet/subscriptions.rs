//! Subscription payloads retain request and acknowledgment ordering.

use mqtt_proto::packet::{Suback, Subscribe, Unsuback, Unsubscribe};

use crate::dialect::ProtocolDialect;
use crate::encode::wire::{WireSink, encode_utf8};
use crate::error::CodecError;

pub(super) fn encode_subscribe<D: ProtocolDialect, S: WireSink>(
    s: &Subscribe,
    body: &mut S,
) -> Result<(), CodecError> {
    body.put_u16(s.packet_id.get());
    D::encode_properties(&s.props, body);
    for req in &s.requests {
        encode_utf8(body, req.filter.as_str())?;
        let opts = D::encode_subscribe_options(&req.options, &req.filter)?;
        body.put_u8(opts);
    }
    Ok(())
}

pub(super) fn encode_suback<D: ProtocolDialect, S: WireSink>(
    s: &Suback,
    body: &mut S,
) -> Result<(), CodecError> {
    body.put_u16(s.packet_id.get());
    D::encode_properties(&s.props, body);
    for e in &s.entries {
        body.put_u8(e.reason as u8);
    }
    Ok(())
}

pub(super) fn encode_unsubscribe<D: ProtocolDialect, S: WireSink>(
    u: &Unsubscribe,
    body: &mut S,
) -> Result<(), CodecError> {
    body.put_u16(u.packet_id.get());
    D::encode_properties(&u.props, body);
    for f in &u.filters {
        encode_utf8(body, f.as_str())?;
    }
    Ok(())
}

pub(super) fn encode_unsuback<D: ProtocolDialect, S: WireSink>(
    u: &Unsuback,
    body: &mut S,
) -> Result<(), CodecError> {
    body.put_u16(u.packet_id.get());
    D::encode_unsuback(u, body);
    Ok(())
}
