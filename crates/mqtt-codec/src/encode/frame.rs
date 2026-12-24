//! Frame envelope: fixed header, Remaining Length, and size-limit enforcement.

use bytes::BytesMut;

use mqtt_proto::{Packet, ProtocolVersion};

use super::packet::encode_body;
use super::wire::CountSink;
use crate::error::CodecError;

/// Encode `Packet` at the end of `dst` (version dispatch).
pub fn encode_packet(
    packet: &Packet,
    version: ProtocolVersion,
    dst: &mut BytesMut,
) -> Result<(), CodecError> {
    encode_packet_with_limit(packet, version, dst, u32::MAX)
}

/// Complete frame length, using the same body serializer as the writer.
pub fn encoded_packet_len(packet: &Packet, version: ProtocolVersion) -> Result<usize, CodecError> {
    let mut body = CountSink::new();
    encode_body(packet, version, &mut body)?;
    checked_packet_len(body.len())
}

pub(crate) fn checked_packet_len(remaining: usize) -> Result<usize, CodecError> {
    if remaining > crate::MAX_REMAINING_LENGTH as usize {
        return Err(CodecError::MalformedRemainingLength);
    }
    let width = match remaining {
        0..=127 => 1,
        128..=16_383 => 2,
        16_384..=2_097_151 => 3,
        _ => 4,
    };
    Ok(1 + width + remaining)
}

pub(crate) fn encode_packet_with_limit(
    packet: &Packet,
    version: ProtocolVersion,
    dst: &mut BytesMut,
    max: u32,
) -> Result<(), CodecError> {
    let start = dst.len();
    // Reserve a worst-case fixed header before the body so no temporary body buffer is needed.
    dst.resize(start + 5, 0);
    let result = match encode_body(packet, version, dst) {
        Ok((kind, flags)) => {
            let remaining = dst.len() - start - 5;
            match checked_packet_len(remaining) {
                Ok(size) if size as u64 <= u64::from(max) => {
                    let header_len = size - remaining;
                    let header_start = start + 5 - header_len;
                    let mut header = [0u8; 5];
                    header[0] = (u8::from(kind) << 4) | flags;
                    write_varint(&mut header[1..], remaining as u32);
                    dst[header_start..start + 5].copy_from_slice(&header[..header_len]);
                    let end = dst.len();
                    dst.copy_within(header_start..end, start);
                    dst.truncate(start + size);
                    Ok(())
                }
                Ok(size) => Err(CodecError::PacketTooLarge { size, max }),
                Err(error) => Err(error),
            }
        }
        Err(error) => Err(error),
    };
    if result.is_err() {
        dst.truncate(start);
    }
    result
}

fn write_varint(dst: &mut [u8], mut value: u32) {
    let mut index = 0;
    loop {
        let byte = (value % 128) as u8;
        value /= 128;
        dst[index] = if value > 0 { byte | 0x80 } else { byte };
        index += 1;
        if value == 0 {
            return;
        }
    }
}
