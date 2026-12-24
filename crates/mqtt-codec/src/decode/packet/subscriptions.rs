//! Subscription payload validation stays ordered after packet ID and properties.

use mqtt_proto::error::MalformedErrorDetail;
use mqtt_proto::packet::{
    PacketId, SubRequest, Suback, SubackEntry, Subscribe, Unsuback, Unsubscribe,
};
use mqtt_proto::topic::TopicFilter;
use mqtt_proto::{PacketKind, ProtoError};

use crate::decode::reader::Reader;
use crate::dialect::ProtocolDialect;
use crate::error::CodecError;

pub(super) fn decode_subscribe<D: ProtocolDialect>(
    r: &mut Reader,
) -> Result<Subscribe, CodecError> {
    let packet_id = PacketId::new(r.u16()?).map_err(CodecError::Proto)?;
    let props = D::decode_properties(r)?;
    let mut requests = Vec::new();
    while r.remaining() > 0 {
        let filter = TopicFilter::new(&r.string()?).map_err(CodecError::Proto)?;
        let opts = r.u8()?;
        let options = D::decode_subscribe_options(opts, &filter)?;
        requests.push(SubRequest { filter, options });
    }
    require_entries(requests.len())?;
    Ok(Subscribe {
        packet_id,
        requests,
        props,
    })
}

pub(super) fn decode_suback<D: ProtocolDialect>(r: &mut Reader) -> Result<Suback, CodecError> {
    let packet_id = PacketId::new(r.u16()?).map_err(CodecError::Proto)?;
    let props = D::decode_properties(r)?;
    let mut entries = Vec::new();
    while r.remaining() > 0 {
        entries.push(SubackEntry {
            reason: D::validate_sub_reason(r.u8()?, PacketKind::Suback)?,
        });
    }
    require_entries(entries.len())?;
    Ok(Suback {
        packet_id,
        entries,
        props,
    })
}

pub(super) fn decode_unsubscribe<D: ProtocolDialect>(
    r: &mut Reader,
) -> Result<Unsubscribe, CodecError> {
    let packet_id = PacketId::new(r.u16()?).map_err(CodecError::Proto)?;
    let props = D::decode_properties(r)?;
    let mut filters = Vec::new();
    while r.remaining() > 0 {
        filters.push(TopicFilter::new(&r.string()?).map_err(CodecError::Proto)?);
    }
    require_entries(filters.len())?;
    Ok(Unsubscribe {
        packet_id,
        filters,
        props,
    })
}

pub(super) fn decode_unsuback<D: ProtocolDialect>(r: &mut Reader) -> Result<Unsuback, CodecError> {
    let packet_id = PacketId::new(r.u16()?).map_err(CodecError::Proto)?;
    let props = D::decode_properties(r)?;
    let entries = D::decode_unsuback_entries(r)?;
    Ok(Unsuback {
        packet_id,
        entries,
        props,
    })
}

fn require_entries(count: usize) -> Result<(), CodecError> {
    if count == 0 {
        return Err(ProtoError::Malformed(MalformedErrorDetail::EmptySubscriptionPayload).into());
    }
    Ok(())
}
