//! Fixed-header handling: complete-frame extraction, flag validation, and version probing.

use bytes::{Buf, Bytes, BytesMut};

use mqtt_proto::error::MalformedErrorDetail;
use mqtt_proto::{Packet, PacketKind, ProtoError, ProtocolVersion};

use super::packet::decode_body;
use super::reader::Reader;
use super::varint::{Varint, read_varint};
use crate::error::CodecError;

/// Maximum protocol Remaining Length (four-byte variable integer limit).
pub const MAX_REMAINING_LENGTH: u32 = 268_435_455;

/// Parse the fixed header and validate framing limits without consuming bytes.
struct FrameHeader {
    kind: PacketKind,
    flags: u8,
    header_len: usize,
    total: usize,
}

enum HeaderScan {
    Empty,
    Incomplete { total: usize },
    Complete(FrameHeader),
}

fn scan_header(src: &[u8], max_packet_size: u32) -> Result<HeaderScan, CodecError> {
    if src.is_empty() {
        return Ok(HeaderScan::Empty);
    }
    let first = src[0];
    let kind = PacketKind::from_u8(first >> 4).ok_or(CodecError::Proto(ProtoError::Malformed(
        MalformedErrorDetail::UnknownPacketType,
    )))?;
    let flags = first & 0x0F;

    // Variable integer (Remaining Length): at most 4 bytes.
    let (remaining, varint_len) = match read_varint(&src[1..]) {
        Varint::Complete(value, width) => (value, width),
        Varint::Incomplete => return Ok(HeaderScan::Empty),
        Varint::Malformed => return Err(CodecError::MalformedRemainingLength),
    };
    if remaining > MAX_REMAINING_LENGTH {
        return Err(CodecError::MalformedRemainingLength);
    }

    let header_len = 1 + varint_len;
    let total = header_len + remaining as usize;
    if total as u64 > u64::from(max_packet_size) {
        return Err(CodecError::PacketTooLarge {
            size: total,
            max: max_packet_size,
        });
    }
    if src.len() < total {
        return Ok(HeaderScan::Incomplete { total });
    }
    Ok(HeaderScan::Complete(FrameHeader {
        kind,
        flags,
        header_len,
        total,
    }))
}

/// Try reading a complete frame from the start of `src`; insufficient data returns `Ok(None)`.
/// On success, remove consumed bytes from `src` and return the parsed `Packet`.
pub fn decode_frame(
    src: &mut BytesMut,
    version: ProtocolVersion,
    max_packet_size: u32,
) -> Result<Option<Packet>, CodecError> {
    let header = match scan_header(src.as_ref(), max_packet_size)? {
        HeaderScan::Empty => return Ok(None),
        HeaderScan::Incomplete { total } => {
            // Reserve before waiting so repeated reads do not grow the buffer incrementally.
            src.reserve(total - src.len());
            return Ok(None);
        }
        HeaderScan::Complete(header) => header,
    };
    validate_flags(header.kind, header.flags)?;

    let mut frame = src.split_to(header.total).freeze();
    frame.advance(header.header_len);
    let mut reader = Reader::new(frame);

    let packet = decode_body(header.kind, header.flags, &mut reader, version)?;
    if reader.remaining() != 0 {
        return Err(ProtoError::Malformed(MalformedErrorDetail::TrailingPacketData).into());
    }
    Ok(Some(packet))
}

fn validate_flags(kind: PacketKind, flags: u8) -> Result<(), CodecError> {
    let required = kind.required_flags();
    if kind != PacketKind::Publish && flags != required {
        return Err(CodecError::InvalidFlags { flags, kind });
    }
    if kind == PacketKind::Publish {
        // QoS value 3 is reserved by the protocol and always malformed.
        let qos_bits = (flags >> 1) & 0b11;
        if qos_bits == 0b11 {
            return Err(CodecError::Proto(ProtoError::Malformed(
                MalformedErrorDetail::PublishQosReserved,
            )));
        }
    }
    Ok(())
}

/// Probe the CONNECT version from raw bytes without fully decoding.
/// Used at connection start to select the codec before decoding a complete frame.
///
/// CONNECT variable header: protocol name (2-byte length + name) + level (1 byte).
/// Skip the fixed header and read the name and level directly.
pub fn probe_connect_version(src: &[u8]) -> Option<ProtocolVersion> {
    if src.len() < 2 {
        return None;
    }
    let kind = PacketKind::from_u8(src[0] >> 4)?;
    if kind != PacketKind::Connect {
        return None;
    }
    let varint_len = match read_varint(&src[1..]) {
        Varint::Complete(_, width) => width,
        _ => return None,
    };
    let mut pos = 1 + varint_len;
    // The protocol name uses a two-byte length prefix and must leave room for the level byte.
    if pos + 2 > src.len() {
        return None;
    }
    let name_len = u16::from_be_bytes([src[pos], src[pos + 1]]) as usize;
    pos += 2;
    if pos + name_len >= src.len() {
        return None;
    }
    let name = std::str::from_utf8(&src[pos..pos + name_len]).ok()?;
    let level = src[pos + name_len];
    ProtocolVersion::from_name_and_level(name, level).ok()
}

/// Convenience decoding of a frame from `Bytes` (tests and non-tokio use).
pub fn decode_bytes(
    buf: &mut Bytes,
    version: ProtocolVersion,
) -> Result<Option<Packet>, CodecError> {
    let header = match scan_header(&buf[..], mqtt_proto::DEFAULT_MAX_PACKET_SIZE)? {
        HeaderScan::Empty | HeaderScan::Incomplete { .. } => return Ok(None),
        HeaderScan::Complete(header) => header,
    };
    validate_flags(header.kind, header.flags)?;
    // Parse over a ref-counted slice so payload Bytes retain this input allocation;
    // advance only after the complete frame decodes successfully.
    let mut frame = buf.slice(..header.total);
    frame.advance(header.header_len);
    let mut reader = Reader::new(frame);
    let packet = decode_body(header.kind, header.flags, &mut reader, version)?;
    if reader.remaining() != 0 {
        return Err(ProtoError::Malformed(MalformedErrorDetail::TrailingPacketData).into());
    }
    buf.advance(header.total);
    Ok(Some(packet))
}

/// Read the byte length of the first complete MQTT frame in the buffer.
/// Return `None` for insufficient data (partial frame) or an invalid variable integer.
///
/// Format: 1 fixed-header byte + variable integer (1-4 bytes) + payload.
pub fn frame_len(src: &[u8]) -> Option<usize> {
    if src.is_empty() {
        return None;
    }
    match read_varint(&src[1..]) {
        Varint::Complete(remaining, width) => Some(1 + width + remaining as usize),
        Varint::Incomplete | Varint::Malformed => None,
    }
}
